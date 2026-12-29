
"""
CivicSignal - Ingestion Runner

Purpose:
Coordinates one complete ingestion execution.

Workflow:
1. Load ingestion and Kafka configuration.
2. Retrieve the Kafka password from Unity Catalog Secrets.
3. Select eligible NEW and UPDATE records.
4. Validate the selected batch.
5. Publish the selected records to Aiven Kafka.
6. Return the actual processing and publishing summaries.

This module coordinates the workflow.
Record selection and Kafka publishing remain in their
respective modules.
"""

import os
from datetime import date

from src.config_loader import load_config
from src.ingestion.api_client import NYC311APIClient
from src.ingestion.record_selector import select_records
from src.ingestion.kafka_producer import CivicSignalKafkaProducer


# ----------------------------------------------------------
# 1. Main ingestion execution
# ----------------------------------------------------------

def run_ingestion(spark, dbutils, run_date, mode):
    """
    Execute one CivicSignal ingestion run.

    Parameters:
        spark:
            Active Databricks Spark session.

        dbutils:
            Databricks utilities used for secret retrieval.

        run_date:
            Execution date as a Python date object.

        mode:
            'initial' or 'recurring', as defined in configuration.

    Returns:
        Dictionary containing processing and publishing summaries.
    """

    # ------------------------------------------------------
    # 2. Validate execution parameters
    # ------------------------------------------------------

    if not isinstance(run_date, date):
        raise TypeError("run_date must be a Python date object.")

    # ------------------------------------------------------
    # 3. Load project configuration
    # ------------------------------------------------------

    ingestion_config = load_config("ingestion_config.yaml")
    kafka_config = load_config("kafka_config.yaml")

    execution_config = ingestion_config["execution"]

    allowed_modes = (
        execution_config["initial_mode"],
        execution_config["recurring_mode"]
    )

    if mode not in allowed_modes:
        raise ValueError(
            f"Unsupported ingestion mode: {mode}. "
            f"Allowed modes: {allowed_modes}"
        )

    connection_config = kafka_config["kafka"]["connection"]

    # The broker and username must be configured in the
    # Databricks execution environment before this function runs.
    required_environment_variables = (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_USERNAME"
    )

    missing_variables = [
        variable
        for variable in required_environment_variables
        if not os.environ.get(variable)
    ]

    if missing_variables:
        raise EnvironmentError(
            "Missing Kafka environment variables: "
            + ", ".join(missing_variables)
        )

    # ------------------------------------------------------
    # 4. Retrieve Kafka password securely
    # ------------------------------------------------------

    kafka_password = dbutils.secrets.get(
        catalog="workspace",
        schema="civic_signal",
        key=connection_config["password_secret_name"]
    )

    if not kafka_password:
        raise ValueError(
            "Kafka password retrieval returned an empty value."
        )

    # ------------------------------------------------------
    # 5. Select eligible NYC 311 records
    # ------------------------------------------------------

    api_client = NYC311APIClient()

    selection_result = select_records(
        client=api_client,
        spark=spark,
        config=ingestion_config,
        run_date=run_date,
        mode=mode
    )

    selected_records = selection_result["selected_records"]
    processing_summary = selection_result["processing_summary"]

    # ------------------------------------------------------
    # 6. Validate selected records
    # ------------------------------------------------------

    daily_limit = ingestion_config["processing"]["daily_record_limit"]

    if len(selected_records) > daily_limit:
        raise ValueError(
            f"Selected record count ({len(selected_records)}) "
            f"exceeds the daily limit ({daily_limit})."
        )

    for item in selected_records:

        if item.get("event_type") not in ("NEW", "UPDATE"):
            raise ValueError(
                "Invalid event type in selected records."
            )

        record = item.get("record")

        if not isinstance(record, dict):
            raise ValueError(
                "Selected event does not contain a valid record."
            )

        if record.get("unique_key") is None:
            raise ValueError(
                "Selected record is missing unique_key."
            )

    # ------------------------------------------------------
    # 7. Publish selected records to Aiven Kafka
    # ------------------------------------------------------

    if selected_records:

        producer = CivicSignalKafkaProducer(
            password=kafka_password
        )

        try:
            # Capture the actual delivery summary returned
            # by the Kafka producer.
            publishing_summary = producer.publish_records(
                selected_records
            )

        finally:
            producer.close()

    else:
        # No Kafka producer is created when there are
        # no records to publish.
        publishing_summary = {
            "topic": kafka_config["topic"]["name"],
            "delivered": 0,
            "failed": 0,
            "total_published": 0
        }

    # ------------------------------------------------------
    # 8. Return execution summary
    # ------------------------------------------------------

    return {
        "run_date": run_date.isoformat(),
        "mode": mode,
        "processing_summary": processing_summary,
        "publishing_summary": publishing_summary
    }
