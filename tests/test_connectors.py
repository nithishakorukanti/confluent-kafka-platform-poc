import json
import os
import pytest


# Path to connector config files
CONNECTORS_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "src", "connectors"
)

JDBC_SOURCE_PATH = os.path.join(CONNECTORS_DIR, "jdbc_source_connector.json")
S3_SINK_PATH = os.path.join(CONNECTORS_DIR, "s3_sink_connector.json")
MONGODB_SINK_PATH = os.path.join(CONNECTORS_DIR, "mongodb_sink_connector.json")


def load_connector_config(path):
    """Load and parse a connector JSON configuration file."""
    with open(path, "r") as f:
        return json.load(f)


class TestJDBCSourceConnector:
    """Tests for the JDBC source connector configuration."""

    def test_jdbc_source_connector_is_valid_json_with_required_fields(self):
        """Test that the JDBC source connector JSON is valid and has required fields."""
        config = load_connector_config(JDBC_SOURCE_PATH)

        assert "name" in config, "Connector must have a 'name' field"
        assert "config" in config, "Connector must have a 'config' field"

        connector_config = config["config"]
        assert "connector.class" in connector_config, "Must specify 'connector.class'"
        assert "connection.url" in connector_config, "Must specify 'connection.url'"
        assert "topic.prefix" in connector_config or "topics" in connector_config, (
            "Must specify topic routing"
        )


class TestS3SinkConnector:
    """Tests for the S3 sink connector configuration."""

    def test_s3_sink_connector_is_valid_json_with_required_fields(self):
        """Test that the S3 sink connector JSON is valid and has required fields."""
        config = load_connector_config(S3_SINK_PATH)

        assert "name" in config, "Connector must have a 'name' field"
        assert "config" in config, "Connector must have a 'config' field"

        connector_config = config["config"]
        assert "connector.class" in connector_config, "Must specify 'connector.class'"
        assert "s3.bucket.name" in connector_config, "Must specify 's3.bucket.name'"
        assert "topics" in connector_config, "Must specify 'topics'"
        assert "s3.region" in connector_config or "aws.s3.region" in connector_config, (
            "Must specify S3 region"
        )


class TestMongoDBSinkConnector:
    """Tests for the MongoDB sink connector configuration."""

    def test_mongodb_sink_connector_is_valid_json_with_required_fields(self):
        """Test that the MongoDB sink connector JSON is valid and has required fields."""
        config = load_connector_config(MONGODB_SINK_PATH)

        assert "name" in config, "Connector must have a 'name' field"
        assert "config" in config, "Connector must have a 'config' field"

        connector_config = config["config"]
        assert "connector.class" in connector_config, "Must specify 'connector.class'"
        assert "connection.uri" in connector_config, "Must specify 'connection.uri'"
        assert "topics" in connector_config, "Must specify 'topics'"
        assert "database" in connector_config, "Must specify 'database'"


class TestAllConnectorsCommonConfig:
    """Cross-cutting tests for all connector configurations."""

    @pytest.fixture(params=[
        ("jdbc_source", JDBC_SOURCE_PATH),
        ("s3_sink", S3_SINK_PATH),
        ("mongodb_sink", MONGODB_SINK_PATH),
    ])
    def connector_config(self, request):
        """Parametrized fixture to load each connector config."""
        name, path = request.param
        return name, load_connector_config(path)

    def test_all_connectors_have_error_tolerance_configured(self, connector_config):
        """Test that all connectors have error tolerance configured."""
        name, config = connector_config
        connector_cfg = config["config"]

        assert "errors.tolerance" in connector_cfg, (
            f"Connector '{name}' must have 'errors.tolerance' configured"
        )
        assert connector_cfg["errors.tolerance"] in ("none", "all"), (
            f"Connector '{name}' errors.tolerance must be 'none' or 'all'"
        )

    def test_all_connectors_use_avro_converter_with_schema_registry(self, connector_config):
        """Test that all connectors use Avro converter with schema registry URL."""
        name, config = connector_config
        connector_cfg = config["config"]

        # Check value converter is Avro
        value_converter = connector_cfg.get(
            "value.converter",
            connector_cfg.get("connector.value.converter", "")
        )
        assert "AvroConverter" in value_converter or "avro" in value_converter.lower(), (
            f"Connector '{name}' must use AvroConverter for value.converter"
        )

        # Check schema registry URL is specified
        sr_url_key = "value.converter.schema.registry.url"
        assert sr_url_key in connector_cfg, (
            f"Connector '{name}' must specify '{sr_url_key}'"
        )
        assert connector_cfg[sr_url_key].startswith("http"), (
            f"Connector '{name}' schema registry URL must be a valid HTTP URL"
        )
