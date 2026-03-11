import json
import os
import pytest
from unittest.mock import MagicMock, patch


# Path to the schema files relative to project root
SCHEMA_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "src", "schemas"
)

ORDER_SCHEMA_V1_PATH = os.path.join(SCHEMA_DIR, "order_v1.avsc")
ORDER_SCHEMA_V2_PATH = os.path.join(SCHEMA_DIR, "order_v2.avsc")


class TestSchemaRegistryClient:
    """Tests for Schema Registry client operations."""

    @patch("src.schemas.schema_manager.SchemaRegistryClient")
    def test_register_schema_calls_registry_client(self, mock_sr_cls, mock_kafka_config):
        """Test that register_schema calls the schema registry client."""
        from src.schemas.schema_manager import SchemaManager

        mock_sr_instance = MagicMock()
        mock_sr_cls.return_value = mock_sr_instance
        mock_sr_instance.register_schema.return_value = 1

        manager = SchemaManager(mock_kafka_config["schema.registry.url"])
        schema_id = manager.register_schema("orders-value", '{"type": "record", "name": "Order", "fields": []}')

        mock_sr_instance.register_schema.assert_called_once()
        assert schema_id == 1

    @patch("src.schemas.schema_manager.SchemaRegistryClient")
    def test_get_latest_schema_returns_schema_object(self, mock_sr_cls, mock_kafka_config):
        """Test that get_latest_schema returns a schema object."""
        from src.schemas.schema_manager import SchemaManager

        mock_sr_instance = MagicMock()
        mock_sr_cls.return_value = mock_sr_instance

        mock_schema = MagicMock()
        mock_schema.schema_str = '{"type": "record", "name": "Order", "fields": []}'
        mock_schema.schema_id = 1
        mock_sr_instance.get_latest_version.return_value = mock_schema

        manager = SchemaManager(mock_kafka_config["schema.registry.url"])
        result = manager.get_latest_schema("orders-value")

        mock_sr_instance.get_latest_version.assert_called_once_with("orders-value")
        assert result is not None

    @patch("src.schemas.schema_manager.SchemaRegistryClient")
    def test_check_compatibility_returns_result(self, mock_sr_cls, mock_kafka_config):
        """Test that check_compatibility returns a compatibility result."""
        from src.schemas.schema_manager import SchemaManager

        mock_sr_instance = MagicMock()
        mock_sr_cls.return_value = mock_sr_instance
        mock_sr_instance.test_compatibility.return_value = True

        manager = SchemaManager(mock_kafka_config["schema.registry.url"])
        is_compatible = manager.check_compatibility(
            "orders-value",
            '{"type": "record", "name": "Order", "fields": []}'
        )

        mock_sr_instance.test_compatibility.assert_called_once()
        assert is_compatible is True


class TestAvroSchemaValidation:
    """Tests for Avro schema JSON structure validation."""

    def _load_schema(self, path):
        """Helper to load and parse a schema file."""
        with open(path, "r") as f:
            return json.load(f)

    def test_schema_v1_is_valid_avro_json(self):
        """Test that schema V1 is a valid Avro JSON schema with required fields."""
        schema = self._load_schema(ORDER_SCHEMA_V1_PATH)

        assert schema["type"] == "record", "Schema type must be 'record'"
        assert "name" in schema, "Schema must have a 'name' field"
        assert "fields" in schema, "Schema must have a 'fields' array"
        assert isinstance(schema["fields"], list), "Fields must be a list"
        assert len(schema["fields"]) > 0, "Schema must have at least one field"

        # Verify essential fields exist
        field_names = [f["name"] for f in schema["fields"]]
        assert "order_id" in field_names, "Schema must have 'order_id' field"
        assert "customer_id" in field_names, "Schema must have 'customer_id' field"
        assert "product" in field_names, "Schema must have 'product' field"
        assert "quantity" in field_names, "Schema must have 'quantity' field"
        assert "price" in field_names, "Schema must have 'price' field"
        assert "status" in field_names, "Schema must have 'status' field"

    def test_schema_v2_includes_shipping_address_field(self):
        """Test that schema V2 includes the shipping_address field."""
        schema = self._load_schema(ORDER_SCHEMA_V2_PATH)

        field_names = [f["name"] for f in schema["fields"]]
        assert "shipping_address" in field_names, (
            "Schema V2 must include 'shipping_address' field"
        )

    def test_schema_v2_backward_compatible_with_v1(self):
        """Test that schema V2 is backward compatible with V1.

        Backward compatibility requires that new fields have default values,
        so consumers using V1 can still read V2 data.
        """
        schema_v1 = self._load_schema(ORDER_SCHEMA_V1_PATH)
        schema_v2 = self._load_schema(ORDER_SCHEMA_V2_PATH)

        v1_field_names = {f["name"] for f in schema_v1["fields"]}
        v2_fields = {f["name"]: f for f in schema_v2["fields"]}

        # All V1 fields must exist in V2
        for field_name in v1_field_names:
            assert field_name in v2_fields, (
                f"V1 field '{field_name}' missing in V2 - breaks backward compatibility"
            )

        # New fields in V2 must have a default value
        new_fields = set(v2_fields.keys()) - v1_field_names
        for field_name in new_fields:
            field = v2_fields[field_name]
            assert "default" in field, (
                f"New field '{field_name}' in V2 must have a 'default' value "
                "for backward compatibility"
            )
