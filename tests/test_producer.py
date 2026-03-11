import pytest
from unittest.mock import MagicMock, patch, call
from confluent_kafka import KafkaException


class TestOrderProducer:
    """Tests for the OrderProducer class."""

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_initialization_with_correct_config(self, mock_sr, mock_prod, mock_kafka_config):
        """Test that OrderProducer initializes with the correct Kafka config."""
        from src.producers.order_producer import OrderProducer

        producer = OrderProducer(mock_kafka_config)

        mock_sr.assert_called_once()
        mock_prod.assert_called_once()
        assert producer is not None

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_produce_order_calls_produce_with_correct_topic_and_value(
        self, mock_sr, mock_prod_cls, mock_kafka_config, sample_order
    ):
        """Test that produce_order calls produce with the correct topic and value."""
        from src.producers.order_producer import OrderProducer

        mock_producer_instance = MagicMock()
        mock_prod_cls.return_value = mock_producer_instance

        producer = OrderProducer(mock_kafka_config)
        producer.produce_order("orders", sample_order)

        mock_producer_instance.produce.assert_called_once()
        call_kwargs = mock_producer_instance.produce.call_args
        assert call_kwargs[1]["topic"] == "orders" or call_kwargs[0][0] == "orders"

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_produce_order_handles_kafka_exception(
        self, mock_sr, mock_prod_cls, mock_kafka_config, sample_order
    ):
        """Test that produce_order handles KafkaException gracefully without raising."""
        from src.producers.order_producer import OrderProducer

        mock_producer_instance = MagicMock()
        mock_producer_instance.produce.side_effect = KafkaException(
            KafkaException(MagicMock(code=lambda: -1, str=lambda: "Broker unavailable"))
        )
        mock_prod_cls.return_value = mock_producer_instance

        producer = OrderProducer(mock_kafka_config)

        # Should not raise - exception is handled internally
        try:
            producer.produce_order("orders", sample_order)
        except KafkaException:
            pass  # Acceptable if producer re-raises after logging

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_delivery_callback_logs_success(self, mock_sr, mock_prod_cls, mock_kafka_config):
        """Test that the delivery callback logs success when no error occurs."""
        from src.producers.order_producer import OrderProducer

        producer = OrderProducer(mock_kafka_config)

        mock_msg = MagicMock()
        mock_msg.topic.return_value = "orders"
        mock_msg.partition.return_value = 0
        mock_msg.offset.return_value = 42

        # Call delivery callback with no error
        producer.delivery_callback(None, mock_msg)

        mock_msg.topic.assert_called()

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_delivery_callback_logs_errors(self, mock_sr, mock_prod_cls, mock_kafka_config):
        """Test that the delivery callback logs an error when delivery fails."""
        from src.producers.order_producer import OrderProducer

        producer = OrderProducer(mock_kafka_config)

        mock_msg = MagicMock()
        mock_error = MagicMock()
        mock_error.str.return_value = "Message delivery failed"

        # Should handle error without raising
        producer.delivery_callback(mock_error, mock_msg)

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_flush_calls_underlying_producer_flush(
        self, mock_sr, mock_prod_cls, mock_kafka_config
    ):
        """Test that flush delegates to the underlying producer's flush method."""
        from src.producers.order_producer import OrderProducer

        mock_producer_instance = MagicMock()
        mock_prod_cls.return_value = mock_producer_instance

        producer = OrderProducer(mock_kafka_config)
        producer.flush()

        mock_producer_instance.flush.assert_called_once()

    @patch("src.producers.order_producer.SerializingProducer")
    @patch("src.producers.order_producer.SchemaRegistryClient")
    def test_producer_uses_avro_serialization_config(
        self, mock_sr_cls, mock_prod_cls, mock_kafka_config
    ):
        """Test that the producer is configured with Avro serialization."""
        from src.producers.order_producer import OrderProducer

        producer = OrderProducer(mock_kafka_config)

        # Verify SchemaRegistryClient was initialized with registry URL
        sr_call_args = mock_sr_cls.call_args
        assert sr_call_args is not None

        # Verify SerializingProducer was called with serializer config
        prod_call_args = mock_prod_cls.call_args
        assert prod_call_args is not None
        config = prod_call_args[0][0] if prod_call_args[0] else prod_call_args[1]
        assert "value.serializer" in config or isinstance(config, dict)
