
"""
CivicSignal - Kafka Producer

Purpose:
Publishes selected NYC 311 complaint events to the
dedicated CivicSignal Kafka topic hosted on Aiven.

Responsibilities:
1. Load Kafka configuration.
2. Configure secure SASL_SSL authentication.
3. Validate the Aiven CA certificate.
4. Serialize NEW and UPDATE events into JSON.
5. Use unique_key as the Kafka message key.
6. Track message delivery and report failures.

Password retrieval is handled by the calling workflow.
This module does not retrieve API records or write to Delta.
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

from src.config_loader import load_config


class CivicSignalKafkaProducer:
    """Publish NYC 311 ingestion events to Aiven Kafka."""

    def __init__(self, password):
        """Initialise the producer using the supplied password."""

        self.config = load_config("kafka_config.yaml")

        kafka_config = self.config["kafka"]
        connection_config = kafka_config["connection"]
        producer_config = self.config["producer"]
        self.message_config = self.config["message"]

        # Resolve broker and username environment variables.
        self.bootstrap_servers = os.path.expandvars(
            connection_config["bootstrap_servers"]
        )
        self.username = os.path.expandvars(
            connection_config["username"]
        )

        if not self.bootstrap_servers or "${" in self.bootstrap_servers:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not configured.")

        if not self.username or "${" in self.username:
            raise ValueError("KAFKA_USERNAME is not configured.")

        if not password:
            raise ValueError("Kafka password is missing.")

        # Validate the CA certificate from the YAML configuration.
        self.ca_certificate_path = Path(
            connection_config["ca_certificate_path"]
        )

        if not self.ca_certificate_path.is_file():
            raise FileNotFoundError(
                f"Aiven CA certificate not found: "
                f"{self.ca_certificate_path}"
            )

        # Validate the security protocol.
        if kafka_config["security_protocol"] != "SASL_SSL":
            raise ValueError("Expected SASL_SSL for Aiven authentication.")

        # Build the Kafka producer configuration.
        self.producer_settings = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": kafka_config["security_protocol"],
            "sasl.mechanism": kafka_config["sasl_mechanism"],
            "sasl.username": self.username,
            "sasl.password": password,
            "ssl.ca.location": str(self.ca_certificate_path),
            "acks": producer_config["acknowledgement"],
            "retries": producer_config["retries"],
            "enable.idempotence": producer_config["enable_idempotence"],
            "compression.type": producer_config["compression_type"]
        }

        self.topic = self.config["topic"]["name"]
        self.producer = Producer(self.producer_settings)

        self.delivered_count = 0
        self.failed_count = 0
        self.delivery_errors = []

    def _delivery_callback(self, error, message):
        """Track successful and failed message deliveries."""

        if error is not None:
            self.failed_count += 1
            self.delivery_errors.append(str(error))
        else:
            self.delivered_count += 1

    def _validate_event(self, item):
        """Validate an event before it is submitted to Kafka."""

        if not isinstance(item, dict):
            raise ValueError("Each selected event must be a dictionary.")

        if "event_type" not in item or "record" not in item:
            raise ValueError(
                "Each selected event must contain event_type and record."
            )

        if not isinstance(item["record"], dict):
            raise ValueError("Event record must be a dictionary.")

        if item["event_type"] not in self.message_config["event_types"]:
            raise ValueError(
                f"Unsupported event type: {item['event_type']}"
            )

        key_field = self.message_config["key_field"]

        if item["record"].get(key_field) is None:
            raise ValueError(
                f"Cannot publish an event without {key_field}."
            )

    def publish_event(self, record, event_type):
        """Publish one NEW or UPDATE event."""

        if event_type not in self.message_config["event_types"]:
            raise ValueError(f"Unsupported event type: {event_type}")

        key_field = self.message_config["key_field"]
        unique_key = record.get(key_field)

        if unique_key is None:
            raise ValueError(f"Record is missing {key_field}.")

        event = {
            self.message_config["event_type_field"]: event_type,
            "record": record
        }

        if self.message_config["include_ingestion_metadata"]:
            event["ingestion_metadata"] = {
                "project": "CivicSignal",
                "ingested_at": datetime.now(timezone.utc).isoformat()
            }

        message_value = json.dumps(
            event,
            ensure_ascii=False,
            default=str
        )

        while True:
            try:
                self.producer.produce(
                    topic=self.topic,
                    key=str(unique_key),
                    value=message_value,
                    callback=self._delivery_callback
                )
                self.producer.poll(0)
                break

            except BufferError:
                self.producer.poll(1)

    def publish_records(self, selected_records):
        """Publish the selected NEW and UPDATE events as one batch."""

        if not selected_records:
            return {
                "topic": self.topic,
                "delivered": 0,
                "failed": 0,
                "total_published": 0
            }

        # Validate the entire batch before submitting any messages.
        for item in selected_records:
            self._validate_event(item)

        self.delivered_count = 0
        self.failed_count = 0
        self.delivery_errors = []

        for item in selected_records:
            self.publish_event(
                record=item["record"],
                event_type=item["event_type"]
            )

        remaining = self.producer.flush(timeout=300)

        if remaining > 0 or self.failed_count > 0:
            raise RuntimeError(
                "Kafka publishing was not fully successful. "
                f"Delivered: {self.delivered_count}, "
                f"Failed: {self.failed_count}, "
                f"Remaining: {remaining}, "
                f"Errors: {self.delivery_errors[:5]}"
            )

        return {
            "topic": self.topic,
            "delivered": self.delivered_count,
            "failed": self.failed_count,
            "total_published": self.delivered_count
        }

    def close(self):
        """Flush outstanding messages before closing."""

        remaining = self.producer.flush(timeout=300)

        if remaining > 0:
            raise RuntimeError(
                f"{remaining} Kafka messages remain undelivered."
            )
