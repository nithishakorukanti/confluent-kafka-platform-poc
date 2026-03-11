"""
Confluent Kafka configuration module.

Provides centralized configuration for all Kafka components including
producers, consumers, admin clients, and Schema Registry.
"""

import logging
import os
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


@dataclass
class KafkaConfig:
    """Confluent Kafka configuration container.

    Loads settings from environment variables with sensible defaults
    for local development against a Confluent Platform installation.
    """

    # Broker settings
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )

    # Schema Registry settings
    schema_registry_url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    )

    # Security settings
    security_protocol: str = field(
        default_factory=lambda: os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    )
    sasl_mechanism: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM", None)
    )
    sasl_username: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME", None)
    )
    sasl_password: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD", None)
    )

    # SSL settings (for Confluent Cloud or mTLS)
    ssl_ca_location: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SSL_CA_LOCATION", None)
    )
    ssl_certificate_location: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SSL_CERTIFICATE_LOCATION", None)
    )
    ssl_key_location: Optional[str] = field(
        default_factory=lambda: os.getenv("KAFKA_SSL_KEY_LOCATION", None)
    )

    # Schema Registry authentication
    schema_registry_api_key: Optional[str] = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_API_KEY", None)
    )
    schema_registry_api_secret: Optional[str] = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_API_SECRET", None)
    )

    def _get_base_config(self) -> Dict[str, Any]:
        """Build the base configuration shared by all clients."""
        config: Dict[str, Any] = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
        }

        if self.sasl_mechanism:
            config["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            config["sasl.username"] = self.sasl_username
        if self.sasl_password:
            config["sasl.password"] = self.sasl_password
        if self.ssl_ca_location:
            config["ssl.ca.location"] = self.ssl_ca_location
        if self.ssl_certificate_location:
            config["ssl.certificate.location"] = self.ssl_certificate_location
        if self.ssl_key_location:
            config["ssl.key.location"] = self.ssl_key_location

        return config

    def get_producer_config(self) -> Dict[str, Any]:
        """Return configuration dict for a confluent_kafka.Producer.

        Enables idempotent delivery for exactly-once semantics:
        - enable.idempotence=true  ensures no duplicate messages
        - acks=all                 waits for all in-sync replicas
        - max.in.flight.requests.per.connection=5  (Kafka >=1.1 safe with idempotence)
        - retries set high for transient failure recovery
        """
        config = self._get_base_config()
        config.update({
            "enable.idempotence": True,
            "acks": "all",
            "max.in.flight.requests.per.connection": 5,
            "retries": 2147483647,
            "delivery.timeout.ms": 120000,
            "linger.ms": 5,
            "batch.size": 16384,
            "compression.type": "snappy",
        })
        logger.info(
            "Producer config created (idempotent=true, acks=all, bootstrap=%s)",
            self.bootstrap_servers,
        )
        return config

    def get_consumer_config(self, group_id: str) -> Dict[str, Any]:
        """Return configuration dict for a confluent_kafka.Consumer.

        Args:
            group_id: The consumer group identifier.

        Settings:
        - auto.offset.reset=earliest  start from the beginning when no committed offset
        - enable.auto.commit=false     manual commit for exactly-once processing
        - isolation.level=read_committed  only read committed transactional messages
        """
        config = self._get_base_config()
        config.update({
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 45000,
            "heartbeat.interval.ms": 3000,
            "fetch.min.bytes": 1,
            "fetch.max.wait.ms": 500,
        })
        logger.info(
            "Consumer config created (group=%s, auto_commit=false, bootstrap=%s)",
            group_id,
            self.bootstrap_servers,
        )
        return config

    def get_admin_config(self) -> Dict[str, Any]:
        """Return configuration dict for confluent_kafka.admin.AdminClient."""
        config = self._get_base_config()
        config.update({
            "request.timeout.ms": 30000,
        })
        logger.info(
            "Admin config created (bootstrap=%s)", self.bootstrap_servers
        )
        return config

    def get_schema_registry_config(self) -> Dict[str, Any]:
        """Return configuration dict for confluent_kafka.schema_registry.SchemaRegistryClient."""
        config: Dict[str, Any] = {
            "url": self.schema_registry_url,
        }

        if self.schema_registry_api_key and self.schema_registry_api_secret:
            config["basic.auth.user.info"] = (
                f"{self.schema_registry_api_key}:{self.schema_registry_api_secret}"
            )

        if self.ssl_ca_location:
            config["ssl.ca.location"] = self.ssl_ca_location

        logger.info(
            "Schema Registry config created (url=%s)", self.schema_registry_url
        )
        return config
