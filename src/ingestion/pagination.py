
"""
CivicSignal - Keyset Pagination

Purpose:
Retrieves NYC 311 complaint records in batches using
keyset pagination.

Instead of skipping a fixed number of records, the next
batch starts after the last successfully processed unique_key.

API communication is handled by the existing NYC311APIClient.
"""

# ----------------------------------------------------------
# 1. Retrieve one keyset batch
# ----------------------------------------------------------

def fetch_keyset_batch(
    client,
    batch_size=1000,
    last_key=None,
    query_params=None
):
    """
    Retrieve one batch of records using keyset pagination.

    Parameters:
        client:
            Existing NYC311APIClient instance.

        batch_size:
            Maximum number of records to retrieve.

        last_key:
            Last successfully processed unique_key.
            None means start from the beginning.

        query_params:
            Optional additional Socrata query parameters.

    Returns:
        A list of complaint records.

    Note:
        The caller should update last_key only after the
        retrieved batch has been successfully processed.
    """

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    # Copy the supplied parameters to avoid modifying
    # the original dictionary.
    params = dict(query_params or {})

    # Add the keyset continuation condition.
    if last_key is not None:

        last_key = str(last_key)

        # Escape single quotes for the Socrata string condition.
        safe_last_key = last_key.replace("'", "''")

        key_condition = f"unique_key > '{safe_last_key}'"

        existing_condition = params.get("$where")

        if existing_condition:
            params["$where"] = (
                f"({existing_condition}) AND ({key_condition})"
            )
        else:
            params["$where"] = key_condition

    # Always retrieve records in ascending key order.
    params["$order"] = "unique_key ASC"

    # Retrieve the batch through the existing API client.
    records = client.fetch_records(
        limit=batch_size,
        query_params=params
    )

    return records
