"""
Kafka cluster health monitoring module.

Provides a HealthChecker class that uses the Confluent Kafka AdminClient
to inspect broker health, consumer lag, schema registry status, cluster
metadata, and topic configuration.
"""

import logging
import time
from typing import Any, Dict, List, Optional

import requests
from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import (
    AdminClient,
    ConfigResource,
    ResourceType,
)

logger = logging.getLogger(__name__)


class HealthChecker:
    """Monitors the health of a Confluent Kafka cluster.

    Args:
        admin_config: Configuration dict for AdminClient
            (from ``KafkaConfig.get_admin_config()``).
        schema_registry_url: URL of the Schema Registry instance
            (e.g. ``http://localhost:8081``).
    """

    def __init__(
        self,
        admin_config: Dict[str, Any],
        schema_registry_url: str = "http://localhost:8081",
    ) -> None:
        try:
            self._admin: AdminClient = AdminClient(admin_config)
            self._schema_registry_url: str = schema_registry_url.rstrip("/")
            logger.info("HealthChecker initialised")
        except KafkaException:
            logger.exception("Failed to initialise AdminClient")
            raise

    # ------------------------------------------------------------------
    # Broker health
    # ------------------------------------------------------------------

    def check_broker_health(self, timeout: float = 10.0) -> Dict[str, Any]:
        """Check the health of all brokers in the cluster.

        Args:
            timeout: Maximum time (seconds) to wait for metadata.

        Returns:
            Dict with keys: status, broker_count, brokers (list of dicts),
            controller_id.
        """
        logger.info("Checking broker health (timeout=%.1fs)", timeout)
        result: Dict[str, Any] = {
            "status": "UNKNOWN",
            "broker_count": 0,
            "brokers": [],
            "controller_id": None,
            "checked_at": time.time(),
        }

        try:
            metadata = self._admin.list_topics(timeout=timeout)
            brokers = metadata.brokers

            result["broker_count"] = len(brokers)
            result["controller_id"] = metadata.controller_id
            result["brokers"] = [
                {
                    "id": broker_id,
                    "host": broker.host,
                    "port": broker.port,
                }
                for broker_id, broker in brokers.items()
            ]
            result["status"] = "HEALTHY" if len(brokers) > 0 else "UNHEALTHY"

            logger.info(
                "Broker health: %s (%d brokers, controller=%s)",
                result["status"],
                result["broker_count"],
                result["controller_id"],
            )

        except KafkaException:
            result["status"] = "UNHEALTHY"
            logger.exception("Broker health check failed")

        return result

    # ------------------------------------------------------------------
    # Consumer lag
    # ------------------------------------------------------------------

    def check_consumer_lag(
        self, group_id: str, topic: str, timeout: float = 10.0
    ) -> Dict[str, Any]:
        """Check consumer lag for a specific consumer group and topic.

        Uses the AdminClient to describe consumer groups and compare
        committed offsets against the high-water marks.

        Args:
            group_id: The consumer group identifier.
            topic: The topic to check lag for.
            timeout: Maximum time (seconds) to wait.

        Returns:
            Dict with keys: status, group_id, topic, total_lag,
            partition_lag (list of per-partition details).
        """
        logger.info(
            "Checking consumer lag (group=%s, topic=%s)", group_id, topic
        )
        result: Dict[str, Any] = {
            "status": "UNKNOWN",
            "group_id": group_id,
            "topic": topic,
            "total_lag": 0,
            "partition_lag": [],
            "checked_at": time.time(),
        }

        try:
            # Get topic metadata to discover partition count
            metadata = self._admin.list_topics(topic=topic, timeout=timeout)
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is None:
                result["status"] = "TOPIC_NOT_FOUND"
                logger.warning("Topic '%s' not found in cluster metadata", topic)
                return result

            partitions = list(topic_metadata.partitions.keys())

            # Describe consumer group to get committed offsets
            from confluent_kafka import Consumer

            temp_consumer_config: Dict[str, Any] = {
                "bootstrap.servers": self._admin._conf_dict.get(
                    "bootstrap.servers", "localhost:9092"
                )
                if hasattr(self._admin, "_conf_dict")
                else "localhost:9092",
                "group.id": group_id,
                "enable.auto.commit": False,
            }

            # Build list of TopicPartitions
            topic_partitions: List[TopicPartition] = [
                TopicPartition(topic, p) for p in partitions
            ]

            # Use a temporary consumer to query committed offsets and watermarks
            temp_consumer = Consumer(temp_consumer_config)
            try:
                committed = temp_consumer.committed(topic_partitions, timeout=timeout)

                total_lag = 0
                for tp in committed:
                    low, high = temp_consumer.get_watermark_offsets(
                        tp, timeout=timeout
                    )
                    committed_offset = tp.offset if tp.offset >= 0 else 0
                    lag = max(0, high - committed_offset)
                    total_lag += lag

                    result["partition_lag"].append({
                        "partition": tp.partition,
                        "committed_offset": committed_offset,
                        "high_watermark": high,
                        "low_watermark": low,
                        "lag": lag,
                    })

                result["total_lag"] = total_lag
                result["status"] = "HEALTHY" if total_lag == 0 else "LAGGING"

                logger.info(
                    "Consumer lag for %s/%s: total_lag=%d status=%s",
                    group_id,
                    topic,
                    total_lag,
                    result["status"],
                )

            finally:
                temp_consumer.close()

        except KafkaException:
            result["status"] = "ERROR"
            logger.exception(
                "Consumer lag check failed (group=%s, topic=%s)",
                group_id,
                topic,
            )

        return result

    # ------------------------------------------------------------------
    # Schema Registry health
    # ------------------------------------------------------------------

    def check_schema_registry(self, timeout: float = 5.0) -> Dict[str, Any]:
        """Check whether Schema Registry is reachable and responsive.

        Args:
            timeout: HTTP request timeout in seconds.

        Returns:
            Dict with keys: status, url, subjects_count, response_time_ms.
        """
        logger.info(
            "Checking Schema Registry health (%s)", self._schema_registry_url
        )
        result: Dict[str, Any] = {
            "status": "UNKNOWN",
            "url": self._schema_registry_url,
            "subjects_count": 0,
            "response_time_ms": 0,
            "checked_at": time.time(),
        }

        try:
            start = time.monotonic()
            response = requests.get(
                f"{self._schema_registry_url}/subjects",
                timeout=timeout,
            )
            elapsed_ms = (time.monotonic() - start) * 1000

            result["response_time_ms"] = round(elapsed_ms, 2)

            if response.status_code == 200:
                subjects = response.json()
                result["subjects_count"] = len(subjects)
                result["status"] = "HEALTHY"
                logger.info(
                    "Schema Registry healthy: %d subjects (%.1fms)",
                    len(subjects),
                    elapsed_ms,
                )
            else:
                result["status"] = "UNHEALTHY"
                logger.warning(
                    "Schema Registry returned HTTP %d", response.status_code
                )

        except requests.RequestException:
            result["status"] = "UNREACHABLE"
            logger.exception("Schema Registry unreachable")

        return result

    # ------------------------------------------------------------------
    # Cluster metadata
    # ------------------------------------------------------------------

    def get_cluster_metadata(self, timeout: float = 10.0) -> Dict[str, Any]:
        """Retrieve full cluster metadata including brokers, topics,
        and partition assignments.

        Args:
            timeout: Maximum time (seconds) to wait for metadata.

        Returns:
            Dict with keys: cluster_id, controller_id, broker_count,
            brokers, topic_count, topics.
        """
        logger.info("Retrieving cluster metadata")
        result: Dict[str, Any] = {
            "cluster_id": None,
            "controller_id": None,
            "broker_count": 0,
            "brokers": [],
            "topic_count": 0,
            "topics": [],
            "checked_at": time.time(),
        }

        try:
            metadata = self._admin.list_topics(timeout=timeout)

            result["cluster_id"] = metadata.cluster_id
            result["controller_id"] = metadata.controller_id
            result["broker_count"] = len(metadata.brokers)
            result["brokers"] = [
                {
                    "id": bid,
                    "host": b.host,
                    "port": b.port,
                }
                for bid, b in metadata.brokers.items()
            ]

            topics_info: List[Dict[str, Any]] = []
            for topic_name, topic_meta in metadata.topics.items():
                partitions_info = [
                    {
                        "id": pid,
                        "leader": p.leader,
                        "replicas": list(p.replicas),
                        "isrs": list(p.isrs),
                    }
                    for pid, p in topic_meta.partitions.items()
                ]
                topics_info.append({
                    "name": topic_name,
                    "partition_count": len(topic_meta.partitions),
                    "partitions": partitions_info,
                })

            result["topic_count"] = len(topics_info)
            result["topics"] = topics_info

            logger.info(
                "Cluster metadata: cluster_id=%s, %d brokers, %d topics",
                result["cluster_id"],
                result["broker_count"],
                result["topic_count"],
            )

        except KafkaException:
            logger.exception("Failed to retrieve cluster metadata")

        return result

    # ------------------------------------------------------------------
    # Topic configuration
    # ------------------------------------------------------------------

    def get_topic_config(
        self, topic: str, timeout: float = 10.0
    ) -> Dict[str, Any]:
        """Retrieve the configuration for a specific topic.

        Args:
            topic: The topic name.
            timeout: Maximum time (seconds) to wait.

        Returns:
            Dict with keys: topic, status, config (dict of config entries).
        """
        logger.info("Retrieving configuration for topic '%s'", topic)
        result: Dict[str, Any] = {
            "topic": topic,
            "status": "UNKNOWN",
            "config": {},
            "checked_at": time.time(),
        }

        try:
            resource = ConfigResource(ResourceType.TOPIC, topic)
            futures = self._admin.describe_configs([resource])

            for res, future in futures.items():
                config_entries = future.result(timeout=timeout)
                result["config"] = {
                    entry.name: {
                        "value": entry.value,
                        "is_default": entry.is_default,
                        "is_read_only": entry.is_read_only,
                        "source": str(entry.source),
                    }
                    for entry in config_entries.values()
                }
                result["status"] = "OK"

            logger.info(
                "Topic '%s' config retrieved (%d entries)",
                topic,
                len(result["config"]),
            )

        except KafkaException:
            result["status"] = "ERROR"
            logger.exception(
                "Failed to retrieve config for topic '%s'", topic
            )

        return result
