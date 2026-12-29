
"""
CivicSignal - Bronze Table Setup

Purpose:
Creates the Bronze Delta table with an explicitly defined schema.

The table stores:
1. Original NYC 311 complaint fields.
2. NEW / UPDATE event classification.
3. Original Kafka event payload.
4. Kafka partition, offset and timestamp.
5. Ingestion metadata.

The table is append-oriented and preserves incoming events.
Existing Bronze data is never overwritten by this module.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    TimestampType,
    BooleanType
)

from src.config_loader import load_config


# ----------------------------------------------------------
# 1. Define Bronze table schema
# ----------------------------------------------------------

BRONZE_SCHEMA = StructType([

    # Event classification
    StructField("event_type", StringType(), True),

    # NYC 311 source fields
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
    StructField("park_borough", StringType(), True),

    # Original event and producer metadata
    StructField("raw_event", StringType(), True),
    StructField("ingestion_metadata", StringType(), True),

    # Kafka metadata
    StructField("kafka_key", StringType(), True),
    StructField("kafka_partition", IntegerType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),

    # Databricks ingestion metadata
    StructField("ingested_at", TimestampType(), True),

    # Event validation status
    StructField("event_valid", BooleanType(), True)
])


# ----------------------------------------------------------
# 2. Create Bronze Delta table
# ----------------------------------------------------------

def create_bronze_table(spark):
    """
    Create the CivicSignal Bronze Delta table if it does not exist.
    """

    config = load_config("ingestion_config.yaml")
    databricks_config = config["databricks"]

    catalog = databricks_config["catalog"]
    schema = databricks_config["schema"]
    table = databricks_config["tables"]["bronze"]

    bronze_table = f"`{catalog}`.`{schema}`.`{table}`"

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`"
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {bronze_table} (
            event_type STRING,
            unique_key STRING,
            created_date STRING,
            closed_date STRING,
            agency STRING,
            agency_name STRING,
            complaint_type STRING,
            descriptor STRING,
            incident_zip STRING,
            incident_address STRING,
            street_name STRING,
            cross_street_1 STRING,
            cross_street_2 STRING,
            address_type STRING,
            city STRING,
            facility_type STRING,
            status STRING,
            resolution_description STRING,
            resolution_action_updated_date STRING,
            community_board STRING,
            police_precinct STRING,
            borough STRING,
            open_data_channel_type STRING,
            park_facility_name STRING,
            park_borough STRING,
            raw_event STRING,
            ingestion_metadata STRING,
            kafka_key STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingested_at TIMESTAMP,
            event_valid BOOLEAN
        )
        USING DELTA
        """
    )

    # Check using the individual table name and namespace.
    if not spark.catalog.tableExists(
        table,
        dbName=f"{catalog}.{schema}"
    ):
        raise RuntimeError(
            f"Bronze table creation failed: {catalog}.{schema}.{table}"
        )

    return f"{catalog}.{schema}.{table}"
