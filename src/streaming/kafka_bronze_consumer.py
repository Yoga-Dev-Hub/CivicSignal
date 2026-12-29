
"""
CivicSignal - Kafka to Bronze Consumer

Purpose:
Consumes NEW and UPDATE events from Aiven Kafka and appends
them to the CivicSignal Bronze Delta table.

Workflow:
1. Load Kafka and ingestion configurations.
2. Retrieve Kafka credentials securely.
3. Load and validate the Aiven CA certificate.
4. Connect to the configured Kafka topic.
5. Parse the producer's JSON event envelope.
6. Extract all 24 NYC 311 source fields.
7. Preserve the raw event and Kafka metadata.
8. Validate the output against the Bronze table schema.
9. Append events to Bronze using Structured Streaming.
10. Maintain a persistent checkpoint.

Execution:
Uses AvailableNow for scheduled incremental processing.
"""

import os

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from src.config_loader import load_config


# ----------------------------------------------------------
# 1. Define the producer message schema
# ----------------------------------------------------------

EVENT_SCHEMA = StructType([

    StructField("event_type", StringType(), True),

    StructField(
        "record",
        StructType([
            StructField("unique_key", StringType(), True),
            StructField("created_date", StringType(), True),
            StructField("closed_date", StringType(), True),
            StructField("agency", StringType(), True),
            StructField("agency_name", StringType(), True),
            StructField("complaint_type", StringType(), True),
            StructField("descriptor", StringType(), True),
            StructField("incident_zip", StringType(), True),
            StructField("incident_address", StringType(), True),
            StructField("street_name", StringType(), True),
            StructField("cross_street_1", StringType(), True),
            StructField("cross_street_2", StringType(), True),
            StructField("address_type", StringType(), True),
            StructField("city", StringType(), True),
            StructField("facility_type", StringType(), True),
            StructField("status", StringType(), True),
            StructField("resolution_description", StringType(), True),
            StructField(
                "resolution_action_updated_date",
                StringType(),
                True
            ),
            StructField("community_board", StringType(), True),
            StructField("police_precinct", StringType(), True),
            StructField("borough", StringType(), True),
            StructField("open_data_channel_type", StringType(), True),
            StructField("park_facility_name", StringType(), True),
            StructField("park_borough", StringType(), True)
        ]),
        True
    ),

    StructField(
        "ingestion_metadata",
        StructType([
            StructField("project", StringType(), True),
            StructField("ingested_at", StringType(), True)
        ]),
        True
    )
])


# ----------------------------------------------------------
# 2. Start Kafka to Bronze streaming
# ----------------------------------------------------------

def start_bronze_consumer(spark, dbutils):
    """
    Start the Databricks Kafka consumer.

    Parameters:
        spark:
            Active Databricks Spark session.

        dbutils:
            Databricks utilities for secure secret retrieval.

    Returns:
        Completed Spark StreamingQuery.
    """

    # ------------------------------------------------------
    # 3. Load configurations
    # ------------------------------------------------------

    kafka_config = load_config("kafka_config.yaml")
    ingestion_config = load_config("ingestion_config.yaml")

    connection_config = kafka_config["kafka"]["connection"]
    consumer_config = kafka_config.get("consumer", {})

    topic_name = kafka_config["topic"]["name"]

    databricks_config = ingestion_config["databricks"]

    catalog = databricks_config["catalog"]
    schema = databricks_config["schema"]
    table = databricks_config["tables"]["bronze"]

    bronze_table = f"{catalog}.{schema}.{table}"

    # ------------------------------------------------------
    # 4. Retrieve Kafka connection credentials
    # ------------------------------------------------------

    bootstrap_servers = os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS"
    )

    kafka_username = os.environ.get(
        "KAFKA_USERNAME"
    )

    if not bootstrap_servers or not kafka_username:
        raise EnvironmentError(
            "KAFKA_BOOTSTRAP_SERVERS and KAFKA_USERNAME "
            "must be configured in the Databricks environment."
        )

    kafka_password = dbutils.secrets.get(
        catalog=catalog,
        schema=schema,
        key=connection_config["password_secret_name"]
    )

    if not kafka_password:
        raise ValueError(
            "Kafka password retrieval returned empty."
        )

    # ------------------------------------------------------
    # 5. Load and validate Aiven CA certificate
    # ------------------------------------------------------

    ca_certificate_path = connection_config[
        "ca_certificate_path"
    ]

    if not os.path.isfile(ca_certificate_path):
        raise FileNotFoundError(
            f"Aiven CA certificate not found: "
            f"{ca_certificate_path}"
        )

    with open(
        ca_certificate_path,
        "r",
        encoding="utf-8"
    ) as file:
        ca_certificate = file.read()

    if (
        "-----BEGIN CERTIFICATE-----" not in ca_certificate
        or "-----END CERTIFICATE-----" not in ca_certificate
    ):
        raise ValueError(
            "The configured CA file is not a valid PEM certificate."
        )

    # ------------------------------------------------------
    # 6. Build SASL authentication configuration
    # ------------------------------------------------------

    safe_username = (
        kafka_username
        .replace("\\", "\\\\")
        .replace('"', '\\"')
    )

    safe_password = (
        kafka_password
        .replace("\\", "\\\\")
        .replace('"', '\\"')
    )

    # Databricks requires its shaded Kafka login module.
    jaas_config = (
        "kafkashaded.org.apache.kafka.common.security.scram."
        "ScramLoginModule required "
        f'username="{safe_username}" '
        f'password="{safe_password}";'
    )

    # ------------------------------------------------------
    # 7. Validate Kafka consumer settings
    # ------------------------------------------------------

    starting_offsets = consumer_config.get(
        "starting_offsets",
        "earliest"
    )

    max_offsets = int(
        consumer_config.get(
            "max_offsets_per_trigger",
            1000
        )
    )

    if starting_offsets not in ("earliest", "latest"):
        raise ValueError(
            "starting_offsets must be 'earliest' or 'latest'."
        )

    if max_offsets <= 0:
        raise ValueError(
            "max_offsets_per_trigger must be greater than zero."
        )

    # ------------------------------------------------------
    # 8. Configure Kafka connection
    # ------------------------------------------------------

    kafka_options = {
        "kafka.bootstrap.servers": bootstrap_servers,
        "subscribe": topic_name,
        "startingOffsets": starting_offsets,
        "maxOffsetsPerTrigger": str(max_offsets),
        "failOnDataLoss": "true",

        "kafka.security.protocol": connection_config[
            "security_protocol"
        ],

        "kafka.sasl.mechanism": connection_config[
            "sasl_mechanism"
        ],

        "kafka.sasl.jaas.config": jaas_config,

        # Aiven CA certificate in PEM format.
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": ca_certificate
    }

    # ------------------------------------------------------
    # 9. Read events from Aiven Kafka
    # ------------------------------------------------------

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .options(**kafka_options)
        .load()
    )

    # ------------------------------------------------------
    # 10. Preserve Kafka metadata and parse JSON
    # ------------------------------------------------------

    parsed_events = (
        kafka_stream
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_event"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp")
        )
        .withColumn(
            "parsed_event",
            F.from_json(
                F.col("raw_event"),
                EVENT_SCHEMA
            )
        )
    )

    # ------------------------------------------------------
    # 11. Extract all Bronze columns
    # ------------------------------------------------------

    bronze_events = parsed_events.select(

        F.col("parsed_event.event_type").alias("event_type"),

        # NYC 311 source fields
        F.col("parsed_event.record.unique_key").alias("unique_key"),
        F.col("parsed_event.record.created_date").alias("created_date"),
        F.col("parsed_event.record.closed_date").alias("closed_date"),
        F.col("parsed_event.record.agency").alias("agency"),
        F.col("parsed_event.record.agency_name").alias("agency_name"),
        F.col("parsed_event.record.complaint_type").alias("complaint_type"),
        F.col("parsed_event.record.descriptor").alias("descriptor"),
        F.col("parsed_event.record.incident_zip").alias("incident_zip"),
        F.col("parsed_event.record.incident_address").alias("incident_address"),
        F.col("parsed_event.record.street_name").alias("street_name"),
        F.col("parsed_event.record.cross_street_1").alias("cross_street_1"),
        F.col("parsed_event.record.cross_street_2").alias("cross_street_2"),
        F.col("parsed_event.record.address_type").alias("address_type"),
        F.col("parsed_event.record.city").alias("city"),
        F.col("parsed_event.record.facility_type").alias("facility_type"),
        F.col("parsed_event.record.status").alias("status"),
        F.col("parsed_event.record.resolution_description").alias(
            "resolution_description"
        ),
        F.col("parsed_event.record.resolution_action_updated_date").alias(
            "resolution_action_updated_date"
        ),
        F.col("parsed_event.record.community_board").alias("community_board"),
        F.col("parsed_event.record.police_precinct").alias("police_precinct"),
        F.col("parsed_event.record.borough").alias("borough"),
        F.col("parsed_event.record.open_data_channel_type").alias(
            "open_data_channel_type"
        ),
        F.col("parsed_event.record.park_facility_name").alias(
            "park_facility_name"
        ),
        F.col("parsed_event.record.park_borough").alias("park_borough"),

        # Raw event and ingestion metadata
        F.col("raw_event"),
        F.to_json(
            F.col("parsed_event.ingestion_metadata")
        ).alias("ingestion_metadata"),

        # Kafka metadata
        F.col("kafka_key"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),

        # Databricks ingestion timestamp
        F.current_timestamp().alias("ingested_at"),

        # Event validation
        (
            F.col("parsed_event").isNotNull()
            & F.col("parsed_event.event_type").isin("NEW", "UPDATE")
            & F.col("parsed_event.record").isNotNull()
            & F.col("parsed_event.record.unique_key").isNotNull()
        ).alias("event_valid")
    )

    # ------------------------------------------------------
    # 12. Verify Bronze table schema compatibility
    # ------------------------------------------------------

    target_schema = spark.table(bronze_table).schema

    source_signature = [
        (field.name, field.dataType.simpleString())
        for field in bronze_events.schema.fields
    ]

    target_signature = [
        (field.name, field.dataType.simpleString())
        for field in target_schema.fields
    ]

    if source_signature != target_signature:
        raise ValueError(
            "Kafka consumer output schema does not match "
            f"the Bronze Delta table: {bronze_table}\n"
            f"Consumer schema: {source_signature}\n"
            f"Bronze schema: {target_signature}"
        )

    # ------------------------------------------------------
    # 13. Configure persistent streaming checkpoint
    # ------------------------------------------------------

    checkpoint_path = (
        "/Volumes/workspace/civic_signal/"
        "civic_signal_checkpoints/"
        "bronze_311_consumer/"
    )

    # ------------------------------------------------------
    # 14. Write available Kafka events into Bronze
    # ------------------------------------------------------

    streaming_query = (
        bronze_events.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .queryName("civicsignal_kafka_to_bronze")
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )

    # Wait until all currently available messages are processed.
    streaming_query.awaitTermination()

    return streaming_query
