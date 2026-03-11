import json
import pytest
from unittest.mock import MagicMock, patch


@pytest.fixture
def mock_kafka_config():
    return {
        "bootstrap.servers": "localhost:9092",
        "schema.registry.url": "http://localhost:8081",
    }


@pytest.fixture
def sample_order():
    return {
        "order_id": "ORD-001",
        "customer_id": "CUST-100",
        "product": "Kafka in Action",
        "quantity": 2,
        "price": 49.99,
        "timestamp": "2026-03-11T10:00:00Z",
        "status": "CREATED",
    }


@pytest.fixture
def sample_order_v2(sample_order):
    return {**sample_order, "shipping_address": "123 Kafka Street, London, UK"}


@pytest.fixture
def mock_admin_client():
    with patch("confluent_kafka.admin.AdminClient") as mock:
        client = MagicMock()
        mock.return_value = client
        yield client


@pytest.fixture
def mock_schema_registry():
    with patch("confluent_kafka.schema_registry.SchemaRegistryClient") as mock:
        client = MagicMock()
        mock.return_value = client
        yield client


@pytest.fixture
def mock_producer():
    with patch("confluent_kafka.SerializingProducer") as mock:
        producer = MagicMock()
        mock.return_value = producer
        yield producer


@pytest.fixture
def mock_consumer():
    with patch("confluent_kafka.DeserializingConsumer") as mock:
        consumer = MagicMock()
        mock.return_value = consumer
        yield consumer
