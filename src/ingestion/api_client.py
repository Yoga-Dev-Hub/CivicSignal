
"""
CivicSignal - NYC 311 API Client

Purpose:
Handles communication with the NYC 311 Open Data API.

This reusable API client is used by both initial manual ingestion
and scheduled recurring ingestion, with record selection and batch
limits controlled by the ingestion pipeline.

Responsibilities:
1. Load API settings from the project configuration.
2. Send HTTP requests to the NYC 311 API.
3. Support pagination and custom Socrata query parameters.
4. Handle temporary request failures.
5. Return retrieved records in JSON format.

This module only retrieves data. Kafka publishing, data
transformation and ingestion orchestration are handled
by separate components.
"""

import time
import requests

from src.config_loader import load_config


# ----------------------------------------------------------
# 1. Load API configuration
# ----------------------------------------------------------

config = load_config("ingestion_config.yaml")
api_config = config["api"]

API_URL = api_config["base_url"]
REQUEST_TIMEOUT = api_config["request_timeout_seconds"]
RETRY_ATTEMPTS = api_config["retry_attempts"]
RETRY_DELAY = api_config["retry_delay_seconds"]


# ----------------------------------------------------------
# 2. Define the API client
# ----------------------------------------------------------

class NYC311APIClient:
    """Client for retrieving complaint records from NYC 311."""

    def __init__(self):
        """Initialise the API client using project settings."""

        self.api_url = API_URL
        self.timeout = REQUEST_TIMEOUT
        self.retry_attempts = RETRY_ATTEMPTS
        self.retry_delay = RETRY_DELAY

    def fetch_records(self, limit=10, offset=0, query_params=None):
        """
        Retrieve NYC 311 complaint records.

        Parameters:
            limit: Maximum number of records to retrieve.
            offset: Number of records to skip.
            query_params: Optional additional Socrata query parameters.

        Returns:
            A list of complaint records in JSON format.

        Example:
            client.fetch_records(limit=5)

            client.fetch_records(
                limit=100,
                query_params={"$where": "status = 'Open'"}
            )
        """

        # Define the default API query parameters.
        params = {
            "$limit": limit,
            "$offset": offset,
            "$order": "unique_key"
        }

        # Add custom query parameters when provided.
        # This supports filtering, grouping and aggregation.
        if query_params:
            params.update(query_params)

        # Attempt the API request with retry handling.
        for attempt in range(1, self.retry_attempts + 1):

            try:
                response = requests.get(
                    self.api_url,
                    params=params,
                    timeout=self.timeout,
                    headers={"Accept": "application/json"}
                )

                # Raise an exception for unsuccessful HTTP responses.
                response.raise_for_status()

                records = response.json()

                # Confirm that the API returned a list.
                if not isinstance(records, list):
                    raise ValueError(
                        "Unexpected API response format. "
                        "Expected a list of records."
                    )

                return records

            except requests.exceptions.HTTPError as error:

                status_code = error.response.status_code

                # Do not retry client errors, except rate limiting.
                if status_code != 429 and status_code < 500:
                    raise

                if attempt == self.retry_attempts:
                    raise

                print(
                    f"Temporary API error ({status_code}). "
                    f"Retrying attempt {attempt + 1}..."
                )

            except requests.exceptions.RequestException as error:

                if attempt == self.retry_attempts:
                    raise RuntimeError(
                        "NYC 311 API request failed after "
                        f"{self.retry_attempts} attempts."
                    ) from error

                print(
                    f"API request failed. "
                    f"Retrying attempt {attempt + 1}..."
                )

            # Wait before attempting the request again.
            time.sleep(self.retry_delay)
