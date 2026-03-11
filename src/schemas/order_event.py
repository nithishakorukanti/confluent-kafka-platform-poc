"""
Avro schema definitions and Schema Registry management for order events.

Demonstrates schema evolution with backward compatibility:
- V1: Core order fields
- V2: Adds optional shipping_address (backward-compatible addition)
"""

import json
import logging
from typing import Any, Dict, Optional

from confluent_kafka.schema_registry import (
    Schema,
    SchemaRegistryClient,
    SchemaRegistryError,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Schema V1 — baseline order event
# ---------------------------------------------------------------------------
ORDER_EVENT_SCHEMA_V1: str = json.dumps({
    "type": "record",
    "name": "OrderEvent",
    "namespace": "com.example.orders",
    "doc": "Represents a single order event in the order lifecycle.",
    "fields": [
        {
            "name": "order_id",
            "type": "string",
            "doc": "Unique identifier for the order."
        },
        {
            "name": "customer_id",
            "type": "string",
            "doc": "Unique identifier for the customer."
        },
        {
            "name": "product",
            "type": "string",
            "doc": "Name or SKU of the product ordered."
        },
        {
            "name": "quantity",
            "type": "int",
            "doc": "Number of units ordered."
        },
        {
            "name": "price",
            "type": "double",
            "doc": "Unit price in GBP."
        },
        {
            "name": "timestamp",
            "type": {
                "type": "long",
                "logicalType": "timestamp-millis"
            },
            "doc": "Epoch-millis when the event was created."
        },
        {
            "name": "status",
            "type": {
                "type": "enum",
                "name": "OrderStatus",
                "symbols": [
                    "CREATED",
                    "CONFIRMED",
                    "PROCESSING",
                    "SHIPPED",
                    "DELIVERED",
                    "CANCELLED"
                ]
            },
            "doc": "Current status of the order."
        }
    ]
})

# ---------------------------------------------------------------------------
# Schema V2 — adds shipping_address (backward-compatible: has default null)
# ---------------------------------------------------------------------------
ORDER_EVENT_SCHEMA_V2: str = json.dumps({
    "type": "record",
    "name": "OrderEvent",
    "namespace": "com.example.orders",
    "doc": "Represents a single order event in the order lifecycle (v2 — includes shipping address).",
    "fields": [
        {
            "name": "order_id",
            "type": "string",
            "doc": "Unique identifier for the order."
        },
        {
            "name": "customer_id",
            "type": "string",
            "doc": "Unique identifier for the customer."
        },
        {
            "name": "product",
            "type": "string",
            "doc": "Name or SKU of the product ordered."
        },
        {
            "name": "quantity",
            "type": "int",
            "doc": "Number of units ordered."
        },
        {
            "name": "price",
            "type": "double",
            "doc": "Unit price in GBP."
        },
        {
            "name": "timestamp",
            "type": {
                "type": "long",
                "logicalType": "timestamp-millis"
            },
            "doc": "Epoch-millis when the event was created."
        },
        {
            "name": "status",
            "type": {
                "type": "enum",
                "name": "OrderStatus",
                "symbols": [
                    "CREATED",
                    "CONFIRMED",
                    "PROCESSING",
                    "SHIPPED",
                    "DELIVERED",
                    "CANCELLED"
                ]
            },
            "doc": "Current status of the order."
        },
        {
            "name": "shipping_address",
            "type": ["null", "string"],
            "default": None,
            "doc": "Optional shipping address added in V2. Default null for backward compatibility."
        }
    ]
})


class SchemaManager:
    """Wrapper around Confluent Schema Registry for registering, retrieving,
    and checking compatibility of Avro schemas.

    Args:
        schema_registry_config: Configuration dict for SchemaRegistryClient
                                (must include 'url' key at minimum).
    """

    def __init__(self, schema_registry_config: Dict[str, Any]) -> None:
        try:
            self._client: SchemaRegistryClient = SchemaRegistryClient(
                schema_registry_config
            )
            logger.info(
                "SchemaManager initialised (registry=%s)",
                schema_registry_config.get("url", "unknown"),
            )
        except Exception:
            logger.exception("Failed to initialise SchemaRegistryClient")
            raise

    def register_schema(self, subject: str, schema_str: str) -> int:
        """Register a new Avro schema under the given subject.

        Args:
            subject: The Schema Registry subject name (e.g. 'orders-value').
            schema_str: JSON-encoded Avro schema string.

        Returns:
            The schema ID assigned by the registry.

        Raises:
            SchemaRegistryError: If the registration fails.
        """
        try:
            schema = Schema(schema_str, schema_type="AVRO")
            schema_id: int = self._client.register_schema(subject, schema)
            logger.info(
                "Registered schema id=%d for subject='%s'", schema_id, subject
            )
            return schema_id
        except SchemaRegistryError:
            logger.exception(
                "Failed to register schema for subject='%s'", subject
            )
            raise

    def get_latest_schema(self, subject: str) -> Optional[Schema]:
        """Retrieve the latest schema for a subject.

        Args:
            subject: The Schema Registry subject name.

        Returns:
            The latest Schema object, or None if the subject does not exist.
        """
        try:
            registered = self._client.get_latest_version(subject)
            logger.info(
                "Retrieved latest schema for subject='%s' (version=%d, id=%d)",
                subject,
                registered.version,
                registered.schema_id,
            )
            return registered.schema
        except SchemaRegistryError as exc:
            if "40401" in str(exc):  # Subject not found
                logger.warning("Subject '%s' not found in registry", subject)
                return None
            logger.exception(
                "Failed to get latest schema for subject='%s'", subject
            )
            raise

    def check_compatibility(self, subject: str, schema_str: str) -> bool:
        """Check whether a schema is compatible with the latest version
        registered under the given subject.

        Args:
            subject: The Schema Registry subject name.
            schema_str: JSON-encoded Avro schema string to test.

        Returns:
            True if the schema is compatible, False otherwise.
        """
        try:
            schema = Schema(schema_str, schema_type="AVRO")
            is_compatible: bool = self._client.test_compatibility(
                subject, schema
            )
            logger.info(
                "Compatibility check for subject='%s': %s",
                subject,
                "PASS" if is_compatible else "FAIL",
            )
            return is_compatible
        except SchemaRegistryError:
            logger.exception(
                "Compatibility check failed for subject='%s'", subject
            )
            raise
