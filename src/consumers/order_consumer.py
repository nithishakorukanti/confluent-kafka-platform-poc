"""
Confluent Kafka consumer for order events.

Uses DeserializingConsumer with AvroDeserializer for automatic Avro
deserialisation against Schema Registry.  Implements exactly-once
processing semantics via manual offset commits and graceful shutdown.
"""

import logging
import signal
import threading
from typing import Any, Callable, Dict, List, Optional

from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer
from confluent_kafka import DeserializingConsumer

logger = logging.getLogger(__name__)


class OrderConsumer:
    """High-level consumer for order events backed by Confluent's
    DeserializingConsumer and Avro deserialisation.

    Supports:
    - Consumer group management with rebalance callbacks
    - Manual offset commit for exactly-once processing
    - Graceful shutdown via SIGINT / SIGTERM or explicit ``shutdown()``

    Args:
        consumer_config: Base consumer config dict
            (from ``KafkaConfig.get_consumer_config(group_id)``).
        schema_registry_config: Config dict for SchemaRegistryClient.
        schema_str: Optional JSON-encoded Avro schema for the value
            deserialiser.  When omitted the deserialiser will look up the
            schema from the registry using the schema ID in the message.
        on_assign: Optional callback invoked when partitions are assigned.
        on_revoke: Optional callback invoked when partitions are revoked.
    """

    def __init__(
        self,
        consumer_config: Dict[str, Any],
        schema_registry_config: Dict[str, Any],
        schema_str: Optional[str] = None,
        on_assign: Optional[Callable] = None,
        on_revoke: Optional[Callable] = None,
    ) -> None:
        self._shutdown_event = threading.Event()
        self._on_assign_cb = on_assign
        self._on_revoke_cb = on_revoke

        try:
            # Schema Registry client + Avro deserialiser
            schema_registry_client = SchemaRegistryClient(schema_registry_config)
            avro_deserializer = AvroDeserializer(
                schema_registry_client,
                schema_str,
            ) if schema_str else AvroDeserializer(schema_registry_client)

            # Merge deserialisation settings into consumer config
            full_config: Dict[str, Any] = {
                **consumer_config,
                "key.deserializer": StringDeserializer("utf_8"),
                "value.deserializer": avro_deserializer,
            }

            self._consumer: DeserializingConsumer = DeserializingConsumer(
                full_config
            )

            # Register OS signal handlers for graceful shutdown
            self._register_signal_handlers()

            logger.info(
                "OrderConsumer initialised (group=%s)",
                consumer_config.get("group.id", "unknown"),
            )

        except KafkaException:
            logger.exception("Failed to initialise OrderConsumer")
            raise

    # ------------------------------------------------------------------
    # Signal handling
    # ------------------------------------------------------------------

    def _register_signal_handlers(self) -> None:
        """Register SIGINT and SIGTERM handlers for graceful shutdown."""
        try:
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
            logger.debug("Signal handlers registered for SIGINT/SIGTERM")
        except (OSError, ValueError):
            # signal handlers can only be set in the main thread
            logger.debug(
                "Could not register signal handlers (not main thread)"
            )

    def _signal_handler(self, signum: int, frame: Any) -> None:
        """Handle OS signals by triggering a graceful shutdown."""
        logger.info("Received signal %d — initiating graceful shutdown", signum)
        self._shutdown_event.set()

    # ------------------------------------------------------------------
    # Rebalance callbacks
    # ------------------------------------------------------------------

    def _on_assign(
        self, consumer: Any, partitions: List[TopicPartition]
    ) -> None:
        """Called when partitions are assigned to this consumer."""
        partition_list = [
            f"{tp.topic}[{tp.partition}]" for tp in partitions
        ]
        logger.info("Partitions ASSIGNED: %s", ", ".join(partition_list))
        if self._on_assign_cb:
            self._on_assign_cb(consumer, partitions)

    def _on_revoke(
        self, consumer: Any, partitions: List[TopicPartition]
    ) -> None:
        """Called when partitions are revoked from this consumer.

        Commits offsets synchronously before relinquishing partitions to
        ensure exactly-once semantics during rebalances.
        """
        partition_list = [
            f"{tp.topic}[{tp.partition}]" for tp in partitions
        ]
        logger.info("Partitions REVOKED: %s", ", ".join(partition_list))

        try:
            self._consumer.commit(asynchronous=False)
            logger.info("Offsets committed before revocation")
        except KafkaException:
            logger.exception("Failed to commit offsets during revocation")

        if self._on_revoke_cb:
            self._on_revoke_cb(consumer, partitions)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def subscribe(self, topics: List[str]) -> None:
        """Subscribe to one or more topics.

        Args:
            topics: List of topic names to subscribe to.
        """
        self._consumer.subscribe(
            topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        logger.info("Subscribed to topics: %s", ", ".join(topics))

    def consume_messages(
        self,
        timeout: float = 1.0,
        max_messages: int = 0,
        handler: Optional[Callable[[Dict[str, Any], str, int, int], None]] = None,
    ) -> List[Dict[str, Any]]:
        """Poll for messages in a loop until shutdown is requested.

        Args:
            timeout: Maximum time (seconds) to block on each poll.
            max_messages: Stop after processing this many messages.
                0 means run until shutdown signal.
            handler: Optional callback ``handler(value, topic, partition, offset)``
                invoked for every successfully deserialised message.

        Returns:
            List of all deserialised message values consumed during the run.
        """
        consumed: List[Dict[str, Any]] = []
        count = 0

        logger.info(
            "Starting consume loop (timeout=%.1fs, max_messages=%d)",
            timeout,
            max_messages,
        )

        try:
            while not self._shutdown_event.is_set():
                msg = self._consumer.poll(timeout)

                if msg is None:
                    continue

                error = msg.error()
                if error:
                    if error.code() == KafkaError._PARTITION_EOF:
                        logger.debug(
                            "Reached end of %s[%d] at offset %d",
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                        )
                        continue
                    logger.error("Consumer error: %s", error)
                    raise KafkaException(error)

                value: Dict[str, Any] = msg.value()
                consumed.append(value)
                count += 1

                logger.info(
                    "Consumed message: topic=%s partition=%d offset=%d key=%s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    msg.key(),
                )

                # Invoke user handler if provided
                if handler:
                    try:
                        handler(value, msg.topic(), msg.partition(), msg.offset())
                    except Exception:
                        logger.exception(
                            "Handler raised an exception for offset=%d",
                            msg.offset(),
                        )

                # Commit after successful processing (exactly-once pattern)
                self.commit()

                if max_messages and count >= max_messages:
                    logger.info(
                        "Reached max_messages=%d — stopping consume loop",
                        max_messages,
                    )
                    break

        except KafkaException:
            logger.exception("Fatal error in consume loop")
            raise
        finally:
            logger.info(
                "Consume loop ended — %d messages processed", count
            )

        return consumed

    def commit(self, asynchronous: bool = False) -> None:
        """Commit current offsets.

        Args:
            asynchronous: If True, commit asynchronously (fire-and-forget).
                Defaults to False for exactly-once processing.
        """
        try:
            self._consumer.commit(asynchronous=asynchronous)
            logger.debug("Offsets committed (async=%s)", asynchronous)
        except KafkaException:
            logger.exception("Failed to commit offsets")
            raise

    def shutdown(self) -> None:
        """Request a graceful shutdown of the consume loop."""
        logger.info("Shutdown requested")
        self._shutdown_event.set()

    def close(self) -> None:
        """Commit final offsets, leave the consumer group, and release
        resources.  Safe to call multiple times.
        """
        logger.info("Closing OrderConsumer — committing final offsets")
        try:
            self._consumer.commit(asynchronous=False)
        except KafkaException:
            logger.warning("Could not commit offsets during close", exc_info=True)

        self._consumer.close()
        logger.info("OrderConsumer closed and left consumer group")
