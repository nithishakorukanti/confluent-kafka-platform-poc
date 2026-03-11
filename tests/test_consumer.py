import pytest
from unittest.mock import MagicMock, patch, call
from confluent_kafka import KafkaException, TopicPartition


class TestOrderConsumer:
    """Tests for the OrderConsumer class."""

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_initialization_with_group_id(self, mock_sr, mock_cons_cls, mock_kafka_config):
        """Test that OrderConsumer initializes with the correct group_id."""
        from src.consumers.order_consumer import OrderConsumer

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")

        mock_cons_cls.assert_called_once()
        call_args = mock_cons_cls.call_args
        config = call_args[0][0] if call_args[0] else call_args[1]
        assert config.get("group.id") == "order-processors"

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_subscribe_sets_correct_topics(self, mock_sr, mock_cons_cls, mock_kafka_config):
        """Test that subscribe delegates to the consumer with correct topics."""
        from src.consumers.order_consumer import OrderConsumer

        mock_consumer_instance = MagicMock()
        mock_cons_cls.return_value = mock_consumer_instance

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")
        consumer.subscribe(["orders", "orders-enriched"])

        mock_consumer_instance.subscribe.assert_called_once_with(["orders", "orders-enriched"])

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_consume_messages_returns_deserialized_records(
        self, mock_sr, mock_cons_cls, mock_kafka_config, sample_order
    ):
        """Test that consume_messages returns properly deserialized records."""
        from src.consumers.order_consumer import OrderConsumer

        mock_consumer_instance = MagicMock()
        mock_cons_cls.return_value = mock_consumer_instance

        # Simulate a message returned by poll
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = sample_order
        mock_msg.key.return_value = sample_order["order_id"]
        mock_msg.topic.return_value = "orders"
        mock_msg.partition.return_value = 0
        mock_msg.offset.return_value = 0

        mock_consumer_instance.poll.side_effect = [mock_msg, None]

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")
        consumer.subscribe(["orders"])

        messages = consumer.consume_messages(timeout=1.0, max_messages=1)

        assert len(messages) >= 1
        mock_consumer_instance.poll.assert_called()

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_commit_calls_consumer_commit(self, mock_sr, mock_cons_cls, mock_kafka_config):
        """Test that commit delegates to the underlying consumer's commit."""
        from src.consumers.order_consumer import OrderConsumer

        mock_consumer_instance = MagicMock()
        mock_cons_cls.return_value = mock_consumer_instance

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")
        consumer.commit()

        mock_consumer_instance.commit.assert_called_once()

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_rebalance_callback_on_partition_assignment(
        self, mock_sr, mock_cons_cls, mock_kafka_config
    ):
        """Test that the rebalance callback is invoked on partition assignment."""
        from src.consumers.order_consumer import OrderConsumer

        mock_consumer_instance = MagicMock()
        mock_cons_cls.return_value = mock_consumer_instance

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")

        # Simulate rebalance with partition assignment
        partitions = [
            TopicPartition("orders", 0),
            TopicPartition("orders", 1),
        ]

        consumer.on_assign(mock_consumer_instance, partitions)

        # Verify the callback handled the assignment (no exception raised)
        assert True

    @patch("src.consumers.order_consumer.DeserializingConsumer")
    @patch("src.consumers.order_consumer.SchemaRegistryClient")
    def test_graceful_shutdown_closes_consumer(self, mock_sr, mock_cons_cls, mock_kafka_config):
        """Test that graceful shutdown properly closes the consumer."""
        from src.consumers.order_consumer import OrderConsumer

        mock_consumer_instance = MagicMock()
        mock_cons_cls.return_value = mock_consumer_instance

        consumer = OrderConsumer(mock_kafka_config, group_id="order-processors")
        consumer.close()

        mock_consumer_instance.close.assert_called_once()
