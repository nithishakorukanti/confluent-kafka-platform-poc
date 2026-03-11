"""
Confluent Kafka producer for order events.

Uses SerializingProducer with AvroSerializer for automatic Avro
serialisation against Schema Registry.  Supports idempotent delivery
and optional transactional semantics.
"""

import logging
from typing import Any, Callable, Dict, Optional

from confluent_kafka import KafkaException
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer,
)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka import SerializingProducer

logger = logging.getLogger(__name__)


def _default_delivery_callback(err: Optional[Any], msg: Any) -> None:
    """Default delivery report callback.

    Called once per produced message to indicate delivery result.
    """
    if err is not None:
        logger.error(
            "Message delivery FAILED: topic=%s partition=%s error=%s",
            msg.topic(),
            msg.partition(),
            err,
        )
    else:
        logger.info(
            "Message DELIVERED: topic=%s partition=%s offset=%s key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key(),
        )


class OrderProducer:
    """High-level producer for order events backed by Confluent's
    SerializingProducer and Avro serialisation.

    Args:
        producer_config: Base producer config dict (from KafkaConfig.get_producer_config()).
        schema_registry_config: Config dict for SchemaRegistryClient.
        schema_str: JSON-encoded Avro schema to use for value serialisation.
        delivery_callback: Optional per-message delivery callback.
            Falls back to ``_default_delivery_callback`` when omitted.
        transactional_id: If provided, enables exactly-once transactional
            delivery.  The producer will call ``init_transactions()``
            during initialisation.
    """

    def __init__(
        self,
        producer_config: Dict[str, Any],
        schema_registry_config: Dict[str, Any],
        schema_str: str,
        delivery_callback: Optional[Callable] = None,
        transactional_id: Optional[str] = None,
    ) -> None:
        self._delivery_callback = delivery_callback or _default_delivery_callback
        self._transactional: bool = transactional_id is not None

        try:
            # Schema Registry client + Avro serialiser
            schema_registry_client = SchemaRegistryClient(schema_registry_config)
            avro_serializer = AvroSerializer(
                schema_registry_client,
                schema_str,
                conf={"auto.register.schemas": True},
            )

            # Merge serialisation settings into producer config
            full_config: Dict[str, Any] = {
                **producer_config,
                "key.serializer": StringSerializer("utf_8"),
                "value.serializer": avro_serializer,
            }

            # Transactional support
            if self._transactional:
                full_config["transactional.id"] = transactional_id
                logger.info(
                    "Transactional producer enabled (id=%s)", transactional_id
                )

            self._producer: SerializingProducer = SerializingProducer(full_config)

            # Initialise transactions if transactional mode is on
            if self._transactional:
                self._producer.init_transactions()
                logger.info("Transactions initialised successfully")

            logger.info("OrderProducer initialised successfully")

        except KafkaException:
            logger.exception("Failed to initialise OrderProducer")
            raise

    def produce_order(
        self,
        topic: str,
        order_data: Dict[str, Any],
        key: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        """Produce a single order event to the specified topic.

        Args:
            topic: Target Kafka topic name.
            order_data: Dictionary matching the Avro schema fields.
            key: Optional message key (defaults to order_data['order_id']).
            headers: Optional message headers as key-value pairs.

        Raises:
            KafkaException: If the produce call fails immediately.
        """
        message_key = key or order_data.get("order_id", "unknown")

        try:
            produce_kwargs: Dict[str, Any] = {
                "topic": topic,
                "key": message_key,
                "value": order_data,
                "on_delivery": self._delivery_callback,
            }

            if headers:
                produce_kwargs["headers"] = [
                    (k, v.encode("utf-8")) for k, v in headers.items()
                ]

            self._producer.produce(**produce_kwargs)
            # Trigger delivery callbacks for previously produced messages
            self._producer.poll(0)

            logger.debug(
                "Enqueued order event: topic=%s key=%s", topic, message_key
            )

        except KafkaException:
            logger.exception(
                "Failed to produce order event: topic=%s key=%s",
                topic,
                message_key,
            )
            raise

    def begin_transaction(self) -> None:
        """Begin a new transaction (transactional mode only)."""
        if not self._transactional:
            raise RuntimeError(
                "Cannot begin transaction: producer is not in transactional mode"
            )
        self._producer.begin_transaction()
        logger.info("Transaction started")

    def commit_transaction(self) -> None:
        """Commit the current transaction (transactional mode only)."""
        if not self._transactional:
            raise RuntimeError(
                "Cannot commit transaction: producer is not in transactional mode"
            )
        self._producer.commit_transaction()
        logger.info("Transaction committed")

    def abort_transaction(self) -> None:
        """Abort the current transaction (transactional mode only)."""
        if not self._transactional:
            raise RuntimeError(
                "Cannot abort transaction: producer is not in transactional mode"
            )
        self._producer.abort_transaction()
        logger.warning("Transaction aborted")

    def flush(self, timeout: float = 10.0) -> int:
        """Block until all buffered messages have been delivered or
        the timeout expires.

        Args:
            timeout: Maximum time to wait in seconds.

        Returns:
            Number of messages still in the queue (0 means all delivered).
        """
        remaining: int = self._producer.flush(timeout)
        if remaining > 0:
            logger.warning(
                "Flush completed with %d messages still in queue", remaining
            )
        else:
            logger.info("Flush completed — all messages delivered")
        return remaining

    def close(self) -> None:
        """Flush pending messages and release producer resources."""
        logger.info("Closing OrderProducer — flushing remaining messages")
        self.flush(timeout=30.0)
        logger.info("OrderProducer closed")
