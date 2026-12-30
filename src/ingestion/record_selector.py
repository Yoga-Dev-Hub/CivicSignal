"""CivicSignal record selection for initial and recurring ingestion.

Initial run:
    Select NEW records created on the configured initial target date.

Recurring run:
    1. Calculate the target data date from the run date and the
       configured recurring date offset.
    2. Build the UPDATE baseline from existing Bronze records created
       on the preceding configured number of target-data dates.
    3. Query the NYC 311 API for those Bronze keys whose current
       :updated_at timestamp falls within the target data date.
    4. Compare the configured business fields with the latest Bronze
       version and select changed records as UPDATE.
    5. Select records created on the target date and not already in
       Bronze as NEW.
    6. Transfer unused UPDATE capacity to NEW, respecting the daily cap.

This module only selects records. It does not publish to Kafka or write
 to Bronze.
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from src.ingestion.pagination import fetch_keyset_batch


def get_bronze_table_name(config):
    databricks = config["databricks"]
    return (
        f'{databricks["catalog"]}.'
        f'{databricks["schema"]}.'
        f'{databricks["tables"]["bronze"]}'
    )


def get_day_window(target_date, timezone_name):
    """Return UTC start/end instants for one local calendar day."""
    local_tz = ZoneInfo(timezone_name)
    start_local = datetime.combine(
        target_date, datetime.min.time(), tzinfo=local_tz
    )
    end_local = start_local + timedelta(days=1)
    return (
        start_local.astimezone(timezone.utc),
        end_local.astimezone(timezone.utc),
    )


def format_timestamp(value):
    return value.strftime("%Y-%m-%dT%H:%M:%S.%f")


def normalise_value(value):
    """Normalise timestamp strings/datetimes; preserve other values."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
    else:
        return value

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    return parsed.isoformat()


def _timestamp_order_value(value):
    if value is None:
        return float("-inf")
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return float("-inf")
    if not isinstance(value, datetime):
        return float("-inf")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.timestamp()


def _bronze_event_order(row):
    return (
        _timestamp_order_value(row.get("ingested_at")),
        _timestamp_order_value(row.get("kafka_timestamp")),
        -1 if row.get("kafka_partition") is None else int(row["kafka_partition"]),
        -1 if row.get("kafka_offset") is None else int(row["kafka_offset"]),
    )


def _latest_rows_by_key(rows):
    latest = {}
    for row in rows:
        item = row.asDict() if hasattr(row, "asDict") else dict(row)
        if item.get("unique_key") is None:
            continue
        key = str(item["unique_key"]).strip()
        current = latest.get(key)
        if current is None or _bronze_event_order(item) > _bronze_event_order(current):
            latest[key] = item
    return latest


def get_bronze_cohort_records(spark, config, cohort_dates, fields):
    """Return latest Bronze rows whose created_date is in cohort_dates."""
    from pyspark.sql import functions as F

    date_values = sorted({value.isoformat() for value in cohort_dates})
    if not date_values:
        return {}

    table = spark.table(get_bronze_table_name(config))
    ordering_fields = [
        "ingested_at", "kafka_timestamp", "kafka_partition", "kafka_offset"
    ]
    columns = list(dict.fromkeys([
        "unique_key", "created_date", *fields, *ordering_fields
    ]))
    rows = (
        table.select(*columns)
        .filter(F.to_date(F.col("created_date")).isin(date_values))
        .collect()
    )
    return _latest_rows_by_key(rows)


def get_bronze_records(spark, config, api_records, fields):
    """Return latest Bronze rows matching API candidate keys."""
    from pyspark.sql import functions as F

    keys = sorted({
        str(record["unique_key"]).strip()
        for record in api_records
        if record.get("unique_key") is not None
    })
    if not keys:
        return {}

    table = spark.table(get_bronze_table_name(config))
    ordering_fields = [
        "ingested_at", "kafka_timestamp", "kafka_partition", "kafka_offset"
    ]
    columns = list(dict.fromkeys(["unique_key", *fields, *ordering_fields]))
    rows = (
        table.select(*columns)
        .filter(F.trim(F.col("unique_key").cast("string")).isin(keys))
        .collect()
    )
    return _latest_rows_by_key(rows)


def identify_new_records(api_records, bronze_keys):
    existing = {str(key).strip() for key in bronze_keys}
    return [
        record for record in api_records
        if record.get("unique_key") is not None
        and str(record["unique_key"]).strip() not in existing
    ]


def identify_updated_records(api_records, bronze_records, fields):
    updated = []
    unchanged = 0
    for record in api_records:
        raw_key = record.get("unique_key")
        if raw_key is None:
            continue
        baseline = bronze_records.get(str(raw_key).strip())
        if baseline is None:
            continue
        changed = any(
            normalise_value(record.get(field)) != normalise_value(baseline.get(field))
            for field in fields
        )
        if changed:
            updated.append(record)
        else:
            unchanged += 1
    return updated, unchanged


def fetch_update_candidates(
    client,
    target_date,
    timezone_name,
    bronze_keys,
    key_chunk_size=100,
):
    """Fetch only existing Bronze keys currently updated on target_date.

    Chunking the IN predicate keeps requests bounded. Each unique_key is
    unique in the source, so a chunk-sized response limit is sufficient.
    """
    if key_chunk_size <= 0:
        raise ValueError("key_chunk_size must be greater than zero.")

    start, end = get_day_window(target_date, timezone_name)
    start_text = format_timestamp(start)
    end_text = format_timestamp(end)
    keys = sorted({str(key).strip() for key in bronze_keys if key is not None})

    for offset in range(0, len(keys), key_chunk_size):
        chunk = keys[offset:offset + key_chunk_size]
        quoted_keys = ",".join(
            "'" + key.replace("'", "''") + "'" for key in chunk
        )
        params = {
            "$select": ":*, *",
            "$where": (
                f"unique_key IN ({quoted_keys}) "
                f"AND :updated_at >= '{start_text}' "
                f"AND :updated_at < '{end_text}'"
            ),
            "$order": "unique_key ASC",
        }
        batch = client.fetch_records(limit=len(chunk), query_params=params)
        if not isinstance(batch, list):
            raise ValueError("API client returned a non-list UPDATE response.")
        if len(batch) > len(chunk):
            raise RuntimeError("UPDATE API response exceeded the key chunk size.")
        chunk_key_set = set(chunk)
        for record in batch:
            if record.get("unique_key") is None:
                raise ValueError("UPDATE API response contains a record without unique_key.")
            if str(record["unique_key"]).strip() not in chunk_key_set:
                raise RuntimeError("UPDATE API returned a key outside the requested Bronze chunk.")

            raw_updated_at = record.get(":updated_at", record.get("updated_at"))
            if raw_updated_at is None:
                raise ValueError(
                    "UPDATE API response is missing :updated_at; "
                    "cannot validate the requested update-date window."
                )
            try:
                parsed_updated_at = datetime.fromisoformat(
                    str(raw_updated_at).replace("Z", "+00:00")
                )
            except ValueError as error:
                raise ValueError(
                    f"Invalid API :updated_at value: {raw_updated_at!r}"
                ) from error
            if parsed_updated_at.tzinfo is None:
                parsed_updated_at = parsed_updated_at.replace(tzinfo=timezone.utc)
            else:
                parsed_updated_at = parsed_updated_at.astimezone(timezone.utc)
            if not (start <= parsed_updated_at < end):
                raise RuntimeError(
                    "UPDATE API returned a record outside the requested "
                    ":updated_at date window."
                )
        if batch:
            yield batch


def fetch_eligible_new_records(
    client,
    spark,
    config,
    target_date,
    limit,
    batch_size=1000,
):
    """Fetch target-date creations and exclude every key already in Bronze."""
    if limit <= 0:
        return []
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    next_date = target_date + timedelta(days=1)
    params = {
        "$where": (
            f"created_date >= '{target_date.isoformat()}T00:00:00' "
            f"AND created_date < '{next_date.isoformat()}T00:00:00'"
        )
    }
    selected = []
    last_key = None
    seen_batch_keys = set()

    while len(selected) < limit:
        batch = fetch_keyset_batch(
            client=client,
            batch_size=batch_size,
            last_key=last_key,
            query_params=params,
        )
        if not batch:
            break
        batch_keys = [
            str(record["unique_key"]).strip()
            for record in batch
            if record.get("unique_key") is not None
        ]
        if len(batch_keys) != len(batch):
            raise ValueError("NEW API batch contains a record without unique_key.")
        if len(batch_keys) != len(set(batch_keys)):
            raise RuntimeError("NEW API batch contains duplicate unique_key values.")
        if any(key in seen_batch_keys for key in batch_keys):
            raise RuntimeError("NEW keyset pagination returned a previously seen key.")
        seen_batch_keys.update(batch_keys)

        bronze = get_bronze_records(spark, config, batch, fields=[])
        eligible = identify_new_records(batch, bronze.keys())
        selected.extend(eligible[:limit - len(selected)])

        next_key = batch_keys[-1]
        if last_key is not None and next_key <= str(last_key):
            raise RuntimeError("NEW keyset pagination did not advance.")
        last_key = next_key
        if len(batch) < batch_size:
            break

    return selected


def select_records(client, spark, config, run_date, mode):
    """Select NEW/UPDATE events using configuration-driven run dates."""
    execution = config["execution"]
    processing = config["processing"]
    api_config = config["api"]
    daily_limit = int(processing["daily_record_limit"])
    if daily_limit <= 0:
        raise ValueError("daily_record_limit must be positive.")

    allocation = processing["allocation"]
    update_percentage = float(allocation["update_percentage"])
    new_percentage = float(allocation["new_record_percentage"])
    if not (0 <= update_percentage <= 100 and 0 <= new_percentage <= 100):
        raise ValueError("Allocation percentages must be between 0 and 100.")
    if abs(update_percentage + new_percentage - 100.0) > 1e-9:
        raise ValueError("UPDATE and NEW allocation percentages must total 100.")

    update_limit = int(daily_limit * update_percentage / 100)
    fields = processing["update_selection"]["fields_to_compare"]
    timezone_name = execution["timezone"]
    batch_size = int(api_config["page_size"])
    if batch_size <= 0:
        raise ValueError("api.page_size must be positive.")

    selected = []
    unchanged_count = 0
    candidates_fetched = 0
    baseline_dates = []

    if mode == execution["initial_mode"]:
        initial_offset = int(processing["new_record_selection"]["date_offset_days"])
        target_date = run_date - timedelta(days=initial_offset)
        new_records = fetch_eligible_new_records(
            client, spark, config, target_date, daily_limit, batch_size
        )
        selected = [{"event_type": "NEW", "record": record} for record in new_records]

    elif mode == execution["recurring_mode"]:
        target_offset = int(execution["recurring_date_offset_days"])
        lookback_days = int(processing["update_selection"]["lookback_days"])
        if target_offset < 0 or lookback_days <= 0:
            raise ValueError("Recurring target offset and UPDATE lookback must be valid.")

        target_date = run_date - timedelta(days=target_offset)
        baseline_dates = [
            target_date - timedelta(days=days_back)
            for days_back in range(1, lookback_days + 1)
        ]

        bronze_baseline = get_bronze_cohort_records(
            spark, config, baseline_dates, fields
        )

        update_records = []
        for batch in fetch_update_candidates(
            client=client,
            target_date=target_date,
            timezone_name=timezone_name,
            bronze_keys=bronze_baseline.keys(),
            key_chunk_size=100,
        ):
            candidates_fetched += len(batch)
            changed, unchanged = identify_updated_records(
                batch, bronze_baseline, fields
            )
            unchanged_count += unchanged
            update_records.extend(changed)

        # De-duplicate API results before applying the configured priority.
        unique_updates = {}
        for record in update_records:
            unique_updates.setdefault(str(record["unique_key"]).strip(), record)

        update_priority = processing["update_selection"].get("priority")
        if update_priority == "most_recent_ingested_complaint_date":
            ordered_updates = sorted(
                unique_updates.values(),
                key=lambda record: (
                    -_timestamp_order_value(record.get("created_date")),
                    str(record.get("unique_key", "")),
                ),
            )
        else:
            raise ValueError(
                f"Unsupported UPDATE priority: {update_priority!r}"
            )

        selected_updates = ordered_updates[:update_limit]
        selected.extend(
            {"event_type": "UPDATE", "record": record}
            for record in selected_updates
        )

        remaining = daily_limit - len(selected)
        new_records = fetch_eligible_new_records(
            client, spark, config, target_date, remaining, batch_size
        )
        selected.extend(
            {"event_type": "NEW", "record": record}
            for record in new_records
        )

    else:
        raise ValueError(f"Unsupported execution mode: {mode}")

    keys = [str(item["record"]["unique_key"]).strip() for item in selected]
    if len(keys) != len(set(keys)):
        raise RuntimeError("Duplicate unique_key detected across selected events.")
    if len(selected) > daily_limit:
        raise RuntimeError("Selected records exceed daily_record_limit.")

    new_count = sum(item["event_type"] == "NEW" for item in selected)
    update_count = sum(item["event_type"] == "UPDATE" for item in selected)

    return {
        "selected_records": selected,
        "processing_summary": {
            "new_records": new_count,
            "updated_records": update_count,
            "unchanged_records": unchanged_count,
            "update_candidates_fetched": candidates_fetched,
            "total_selected": len(selected),
            "target_date": target_date.isoformat(),
            "update_baseline_dates": [value.isoformat() for value in baseline_dates],
        },
    }
