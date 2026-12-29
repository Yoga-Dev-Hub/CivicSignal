
"""
CivicSignal - Record Selector

Purpose:
Identifies NEW and UPDATE NYC 311 complaint records.

Initial execution:
    - Fetches eligible NEW complaints.
    - Selects up to 15,000 records.

Recurring execution:
    1. Discovers records using :updated_at.
    2. Checks yesterday first.
    3. Checks one additional day back if needed.
    4. Uses composite keyset pagination:
           :updated_at DESC, unique_key ASC
    5. Compares candidates with the Bronze Delta table.
    6. Selects up to 45% of the daily limit as UPDATE events.
    7. Fills remaining capacity with NEW events.

Responsibilities:
    - API candidate discovery
    - Bronze comparison
    - NEW / UPDATE classification
    - Daily allocation

API communication is handled by NYC311APIClient.
Kafka publishing and Bronze writing are handled separately.
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from src.ingestion.pagination import fetch_keyset_batch


# ----------------------------------------------------------
# 1. Configuration and date helpers
# ----------------------------------------------------------

def get_bronze_table_name(config):
    """Build the fully qualified Bronze table name."""

    databricks = config["databricks"]

    return (
        f'{databricks["catalog"]}.'
        f'{databricks["schema"]}.'
        f'{databricks["tables"]["bronze"]}'
    )


def get_day_window(target_date, timezone_name):
    """Convert a local calendar day into UTC boundaries."""

    local_tz = ZoneInfo(timezone_name)

    start_local = datetime.combine(
        target_date,
        datetime.min.time(),
        tzinfo=local_tz
    )

    end_local = start_local + timedelta(days=1)

    return (
        start_local.astimezone(timezone.utc),
        end_local.astimezone(timezone.utc)
    )


def format_timestamp(value):
    """Format a datetime as a Socrata-compatible UTC timestamp."""

    return value.strftime("%Y-%m-%dT%H:%M:%S.%f")


def normalise_value(value):
    """Normalise timestamp values before comparing API and Bronze data."""

    if value is None:
        return None

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        else:
            value = value.astimezone(timezone.utc)

        return value.isoformat()

    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            else:
                parsed = parsed.astimezone(timezone.utc)

            return parsed.isoformat()

        except ValueError:
            return value

    return value


# ----------------------------------------------------------
# 2. Read matching Bronze records
# ----------------------------------------------------------

def get_bronze_records(spark, config, api_records, fields):
    """
    Read only Bronze records matching the API candidate keys.
    """

    if not api_records:
        return {}

    table_name = get_bronze_table_name(config)

    candidate_keys = list({
        str(record["unique_key"])
        for record in api_records
        if record.get("unique_key") is not None
    })

    if not candidate_keys:
        return {}

    bronze_df = spark.table(table_name)

    rows = (
        bronze_df
        .select("unique_key", *fields)
        .filter(
            bronze_df["unique_key"]
            .cast("string")
            .isin(candidate_keys)
        )
        .collect()
    )

    return {
        str(row["unique_key"]): row.asDict()
        for row in rows
    }


# ----------------------------------------------------------
# 3. Identify NEW records
# ----------------------------------------------------------

def identify_new_records(api_records, bronze_keys):
    """Identify API records not already present in Bronze."""

    return [
        record
        for record in api_records
        if record.get("unique_key") is not None
        and str(record["unique_key"]) not in bronze_keys
    ]


# ----------------------------------------------------------
# 4. Identify UPDATE records
# ----------------------------------------------------------

def identify_updated_records(api_records, bronze_records, fields):
    """Identify existing records with changed tracked fields."""

    updated_records = []
    unchanged_count = 0

    for record in api_records:

        key = record.get("unique_key")

        if key is None:
            continue

        existing = bronze_records.get(str(key))

        if existing is None:
            continue

        changed = any(
            normalise_value(record.get(field))
            != normalise_value(existing.get(field))
            for field in fields
        )

        if changed:
            updated_records.append(record)
        else:
            unchanged_count += 1

    return updated_records, unchanged_count


# ----------------------------------------------------------
# 5. Composite keyset pagination for update discovery
# ----------------------------------------------------------

def fetch_update_candidates(
    client,
    target_date,
    timezone_name,
    batch_size,
    max_candidates
):
    """
    Retrieve update candidates in composite-keyset batches.

    Sort order:
        :updated_at DESC, unique_key ASC

    Cursor condition:
        :updated_at < last_timestamp
        OR
        (
            :updated_at = last_timestamp
            AND unique_key > last_unique_key
        )

    This allows pagination through records sharing the
    same :updated_at timestamp without using OFFSET.
    """

    start_time, end_time = get_day_window(
        target_date,
        timezone_name
    )

    start_text = format_timestamp(start_time)
    end_text = format_timestamp(end_time)

    last_timestamp = None
    last_unique_key = None

    fetched_count = 0

    while fetched_count < max_candidates:

        current_batch_size = min(
            batch_size,
            max_candidates - fetched_count
        )

        conditions = [
            f":updated_at >= '{start_text}'",
            f":updated_at < '{end_text}'"
        ]

        if last_timestamp is not None:

            safe_timestamp = last_timestamp.replace("'", "''")
            safe_key = str(last_unique_key).replace("'", "''")

            cursor_condition = (
                f"(:updated_at < '{safe_timestamp}' "
                f"OR (:updated_at = '{safe_timestamp}' "
                f"AND unique_key > '{safe_key}'))"
            )

            conditions.append(cursor_condition)

        query_params = {
            "$where": " AND ".join(
                f"({condition})"
                for condition in conditions
            ),
            "$order": ":updated_at DESC, unique_key ASC"
        }

        batch = client.fetch_records(
            limit=current_batch_size,
            query_params=query_params
        )

        if not batch:
            break

        yield batch

        fetched_count += len(batch)

        last_record = batch[-1]

        last_timestamp = last_record.get(":updated_at")
        last_unique_key = last_record.get("unique_key")

        if last_timestamp is None or last_unique_key is None:
            raise ValueError(
                "Update pagination cannot continue because "
                "the API response is missing :updated_at "
                "or unique_key."
            )

        if len(batch) < current_batch_size:
            break

# ----------------------------------------------------------
# 6. Fetch NEW complaints using keyset pagination
# ----------------------------------------------------------

def fetch_new_records(
    client,
    run_date,
    date_offset,
    limit,
    batch_size=1000
):
    """
    Fetch NEW complaints for the configured date using keyset
    pagination on unique_key.

    Retrieves records in batches until the requested limit
    is reached or no more eligible records are available.
    """

    if limit <= 0:
        return []

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    target_date = run_date - timedelta(days=date_offset)
    next_date = target_date + timedelta(days=1)

    query_params = {
        "$where": (
            f"created_date >= '{target_date.isoformat()}T00:00:00' "
            f"AND created_date < '{next_date.isoformat()}T00:00:00'"
        )
    }

    selected_records = []
    last_key = None

    while len(selected_records) < limit:

        current_batch_size = min(
            batch_size,
            limit - len(selected_records)
        )

        batch = fetch_keyset_batch(
            client=client,
            batch_size=current_batch_size,
            last_key=last_key,
            query_params=query_params
        )

        if not batch:
            break

        # Every record must have a unique key so the next
        # pagination cursor can be established safely.
        for record in batch:
            if record.get("unique_key") is None:
                raise ValueError(
                    "NEW record is missing unique_key. "
                    "Cannot continue keyset pagination."
                )

            selected_records.append(record)

            if len(selected_records) >= limit:
                break

        # Advance the cursor using the final record in this batch.
        next_key = batch[-1].get("unique_key")

        if next_key is None or str(next_key) == str(last_key):
            raise ValueError(
                "NEW record pagination did not advance. "
                "Stopping to prevent duplicate retrieval."
            )

        last_key = next_key

        if len(batch) < current_batch_size:
            break

    return selected_records

# ----------------------------------------------------------
# 7. Main selection function
# ----------------------------------------------------------

def select_records(client, spark, config, run_date, mode):
    """
    Select NEW and UPDATE records within the daily limit.

    Args:
        client: NYC311APIClient instance.
        spark: Active Databricks Spark session.
        config: Loaded ingestion configuration.
        run_date: Python date for the execution.
        mode: Initial or recurring execution mode.

    Returns:
        Dictionary containing selected records and summary.
    """

    execution = config["execution"]
    processing = config["processing"]
    api_config = config["api"]

    daily_limit = processing["daily_record_limit"]

    update_percentage = processing["allocation"][
        "update_percentage"
    ]

    update_limit = int(
        daily_limit * update_percentage / 100
    )

    comparison_fields = processing["update_selection"][
        "fields_to_compare"
    ]

    date_offset = processing["new_record_selection"][
        "date_offset_days"
    ]

    timezone_name = execution["timezone"]

    batch_size = api_config["page_size"]

    selected_records = []
    selected_updates = []
    unchanged_count = 0
    candidates_fetched = 0

    # ------------------------------------------------------
    # INITIAL EXECUTION
    # ------------------------------------------------------

    if mode == execution["initial_mode"]:

        new_records = fetch_new_records(
            client,
            run_date,
            date_offset,
            daily_limit
        )

        selected_records = [
            {
                "event_type": "NEW",
                "record": record
            }
            for record in new_records[:daily_limit]
        ]

    # ------------------------------------------------------
    # RECURRING EXECUTION
    # ------------------------------------------------------

    elif mode == execution["recurring_mode"]:

        # Check yesterday, then one additional day back.
        for days_back in (1, 2):

            if len(selected_updates) >= update_limit:
                break

            target_date = run_date - timedelta(days=days_back)

            for candidate_batch in fetch_update_candidates(
                client=client,
                target_date=target_date,
                timezone_name=timezone_name,
                batch_size=batch_size,
                max_candidates=daily_limit
            ):

                candidates_fetched += len(candidate_batch)

                bronze_records = get_bronze_records(
                    spark,
                    config,
                    candidate_batch,
                    comparison_fields
                )

                actual_updates, unchanged = identify_updated_records(
                    candidate_batch,
                    bronze_records,
                    comparison_fields
                )

                unchanged_count += unchanged

                remaining_update_slots = (
                    update_limit - len(selected_updates)
                )

                selected_updates.extend(
                    actual_updates[:remaining_update_slots]
                )

                if len(selected_updates) >= update_limit:
                    break

        # Add UPDATE events.
        selected_records.extend([
            {
                "event_type": "UPDATE",
                "record": record
            }
            for record in selected_updates
        ])

        # Fill unused capacity with NEW records.
        remaining_capacity = daily_limit - len(selected_records)

        if remaining_capacity > 0:

            new_records = fetch_new_records(
                client,
                run_date,
                date_offset,
                remaining_capacity
            )

            selected_records.extend([
                {
                    "event_type": "NEW",
                    "record": record
                }
                for record in new_records[:remaining_capacity]
            ])

    else:
        raise ValueError(
            f"Unsupported execution mode: {mode}"
        )

    # ------------------------------------------------------
    # 8. PROCESSING SUMMARY
    # ------------------------------------------------------

    new_count = sum(
        item["event_type"] == "NEW"
        for item in selected_records
    )

    update_count = sum(
        item["event_type"] == "UPDATE"
        for item in selected_records
    )

    return {
        "selected_records": selected_records,
        "processing_summary": {
            "new_records": new_count,
            "updated_records": update_count,
            "unchanged_records": unchanged_count,
            "update_candidates_fetched": candidates_fetched,
            "total_selected": len(selected_records)
        }
    }
