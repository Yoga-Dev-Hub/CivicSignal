
"""
CivicSignal - Ingestion Runner

Purpose:
    Coordinates one complete NYC 311 ingestion execution.

Workflow:
    1. Load ingestion and Kafka configuration.
    2. Validate execution parameters.
    3. Apply optional runtime configuration overrides.
    4. Retrieve the Kafka password from Unity Catalog Secrets.
    5. Select eligible NEW and UPDATE records.
    6. Validate the selected batch.
    7. Publish selected records to Aiven Kafka.
    8. Return processing and publishing summaries.

Design principles:
    - Configuration is loaded from the existing YAML files.
    - Runtime overrides modify only the in-memory configuration.
    - Existing Run 01 and Run 02 behaviour is preserved when
      no runtime override is supplied.
    - Record selection and Kafka publishing remain in their
      respective modules.
    - The same ingestion function can be called by Databricks
      Jobs and Apache Airflow.
"""

import os
from datetime import date

from src.config_loader import load_config
from src.ingestion.api_client import NYC311APIClient
from src.ingestion.record_selector import select_records
from src.ingestion.kafka_producer import CivicSignalKafkaProducer


# ==========================================================
# 1. MAIN INGESTION EXECUTION
# ==========================================================

def run_ingestion(
    spark,
    dbutils,
    run_date,
    mode,
    recurring_date_offset_days=None
):
    """
    Execute one CivicSignal ingestion run.

    Parameters:
        spark:
            Active Databricks Spark session.

        dbutils:
            Databricks utilities used for secure secret retrieval.

        run_date:
            Execution date as a Python date object.

        mode:
            'initial' or 'recurring', as defined in configuration.

        recurring_date_offset_days:
            Optional runtime override for the recurring target-date
            offset.

            Example:
                run_date = 2027-01-01
                recurring_date_offset_days = 4

                Target data date = 2026-12-28

            When None, the existing YAML configuration value is used.

            The override changes only the in-memory configuration.
            The original YAML file is never modified.

    Returns:
        Dictionary containing:
            - run_date
            - mode
            - processing_summary
            - publishing_summary
    """

    # ------------------------------------------------------
    # 2. VALIDATE EXECUTION DATE
    # ------------------------------------------------------

    if not isinstance(run_date, date):
        raise TypeError(
            "run_date must be a Python date object."
        )

    # ------------------------------------------------------
    # 3. LOAD PROJECT CONFIGURATION
    # ------------------------------------------------------

    ingestion_config = load_config("ingestion_config.yaml")
    kafka_config = load_config("kafka_config.yaml")

    execution_config = ingestion_config["execution"]

    # ------------------------------------------------------
    # 4. VALIDATE INGESTION MODE
    # ------------------------------------------------------

    allowed_modes = (
        execution_config["initial_mode"],
        execution_config["recurring_mode"]
    )

    if mode not in allowed_modes:
        raise ValueError(
            f"Unsupported ingestion mode: {mode}. "
            f"Allowed modes: {allowed_modes}"
        )

    # ------------------------------------------------------
    # 5. APPLY OPTIONAL RUNTIME CONFIGURATION OVERRIDE
    # ------------------------------------------------------

    # The recurring date offset can be supplied by an
    # orchestration tool such as Databricks Jobs or Airflow.
    #
    # If no override is supplied, the original YAML value
    # remains in use.
    #
    # This update affects only the in-memory dictionary.

    if recurring_date_offset_days is not None:

        if mode != execution_config["recurring_mode"]:
            raise ValueError(
                "Date offset override is only allowed "
                "for recurring ingestion."
            )

        try:
            recurring_date_offset_days = int(
                recurring_date_offset_days
            )

        except (TypeError, ValueError):
            raise ValueError(
                "Recurring date offset must be a valid integer."
            )

        if recurring_date_offset_days < 0:
            raise ValueError(
                "Recurring date offset cannot be negative."
            )

        ingestion_config["execution"][
            "recurring_date_offset_days"
        ] = recurring_date_offset_days

    # ------------------------------------------------------
    # 6. VALIDATE KAFKA ENVIRONMENT CONFIGURATION
    # ------------------------------------------------------

    connection_config = kafka_config["kafka"]["connection"]

    # Broker address and username must be available
    # in the Databricks execution environment.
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
    # 7. RETRIEVE KAFKA PASSWORD SECURELY
    # ------------------------------------------------------

    # The password is retrieved from Unity Catalog Secrets.
    # It is never stored in the configuration file or
    # printed in notebook output.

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
    # 8. SELECT ELIGIBLE NYC 311 RECORDS
    # ------------------------------------------------------

    # The existing record selector handles:
    # - Target-date NEW record selection.
    # - Previous-date UPDATE baseline.
    # - Updated-at candidate discovery.
    # - Business-field comparison.
    # - Daily allocation and selection limits.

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
    # 9. VALIDATE SELECTED RECORDS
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
    # 10. PUBLISH SELECTED RECORDS TO AIVEN KAFKA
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
        # Avoid creating a Kafka producer when there are
        # no eligible records to publish.

        publishing_summary = {
            "topic": kafka_config["topic"]["name"],
            "delivered": 0,
            "failed": 0,
            "total_published": 0
        }

    # ------------------------------------------------------
    # 11. RETURN EXECUTION SUMMARY
    # ------------------------------------------------------

    return {
        "run_date": run_date.isoformat(),
        "mode": mode,
        "processing_summary": processing_summary,
        "publishing_summary": publishing_summary
    }
