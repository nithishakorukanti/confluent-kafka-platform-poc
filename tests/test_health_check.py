import pytest
from unittest.mock import MagicMock, patch
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient


class TestHealthChecker:
    """Tests for the Kafka cluster health check module."""

    @patch("src.monitoring.health_check.AdminClient")
    def test_check_broker_health_returns_status_dict(self, mock_admin_cls, mock_kafka_config):
        """Test that check_broker_health returns a status dictionary."""
        from src.monitoring.health_check import HealthChecker

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin

        # Simulate cluster metadata
        mock_metadata = MagicMock()
        mock_broker = MagicMock()
        mock_broker.id = 1
        mock_broker.host = "broker"
        mock_broker.port = 29092
        mock_metadata.brokers = {1: mock_broker}
        mock_admin.list_topics.return_value = mock_metadata

        checker = HealthChecker(mock_kafka_config)
        status = checker.check_broker_health()

        assert isinstance(status, dict), "Health check must return a dict"
        assert "status" in status, "Result must contain 'status' key"
        assert status["status"] in ("healthy", "unhealthy", "degraded")

    @patch("src.monitoring.health_check.AdminClient")
    def test_check_consumer_lag_monitors_lag_per_partition(
        self, mock_admin_cls, mock_kafka_config
    ):
        """Test that check_consumer_lag returns lag information per partition."""
        from src.monitoring.health_check import HealthChecker

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin

        # Simulate consumer group lag data
        mock_admin.list_consumer_group_offsets.return_value = MagicMock()

        checker = HealthChecker(mock_kafka_config)
        lag_info = checker.check_consumer_lag("order-processors")

        assert isinstance(lag_info, dict), "Lag info must be a dict"
        assert "group_id" in lag_info, "Lag info must contain 'group_id'"
        assert lag_info["group_id"] == "order-processors"

    @patch("src.monitoring.health_check.AdminClient")
    @patch("src.monitoring.health_check.requests")
    def test_check_schema_registry_returns_status(
        self, mock_requests, mock_admin_cls, mock_kafka_config
    ):
        """Test that check_schema_registry returns registry status."""
        from src.monitoring.health_check import HealthChecker

        mock_admin_cls.return_value = MagicMock()

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"subjects": ["orders-value"]}
        mock_requests.get.return_value = mock_response

        checker = HealthChecker(mock_kafka_config)
        status = checker.check_schema_registry()

        assert isinstance(status, dict), "Schema registry status must be a dict"
        assert "status" in status, "Result must contain 'status' key"

    @patch("src.monitoring.health_check.AdminClient")
    def test_get_cluster_metadata_returns_broker_and_topic_info(
        self, mock_admin_cls, mock_kafka_config
    ):
        """Test that get_cluster_metadata returns broker and topic information."""
        from src.monitoring.health_check import HealthChecker

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin

        mock_metadata = MagicMock()
        mock_broker = MagicMock()
        mock_broker.id = 1
        mock_broker.host = "broker"
        mock_broker.port = 29092
        mock_metadata.brokers = {1: mock_broker}

        mock_topic = MagicMock()
        mock_topic.topic = "orders"
        mock_topic.partitions = {0: MagicMock(), 1: MagicMock(), 2: MagicMock()}
        mock_metadata.topics = {"orders": mock_topic}

        mock_admin.list_topics.return_value = mock_metadata

        checker = HealthChecker(mock_kafka_config)
        metadata = checker.get_cluster_metadata()

        assert isinstance(metadata, dict), "Cluster metadata must be a dict"
        assert "brokers" in metadata, "Metadata must contain 'brokers'"
        assert "topics" in metadata, "Metadata must contain 'topics'"
        assert len(metadata["brokers"]) > 0, "Must have at least one broker"

    @patch("src.monitoring.health_check.AdminClient")
    def test_health_checker_handles_connection_errors(
        self, mock_admin_cls, mock_kafka_config
    ):
        """Test that health checker handles connection errors gracefully."""
        from src.monitoring.health_check import HealthChecker

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin
        mock_admin.list_topics.side_effect = KafkaException(
            MagicMock(code=lambda: -195, str=lambda: "Broker transport failure")
        )

        checker = HealthChecker(mock_kafka_config)
        status = checker.check_broker_health()

        assert isinstance(status, dict), "Must return a dict even on error"
        assert status["status"] == "unhealthy", "Status must be 'unhealthy' on connection failure"
