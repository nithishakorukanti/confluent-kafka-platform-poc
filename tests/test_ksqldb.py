import os
import pytest


# Path to the ksqlDB SQL file
KSQLDB_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "src", "ksqldb"
)
KSQLDB_SQL_PATH = os.path.join(KSQLDB_DIR, "queries.sql")


class TestKsqlDBQueries:
    """Validation tests for ksqlDB SQL definitions."""

    def _read_sql(self):
        """Helper to read the SQL file content."""
        with open(KSQLDB_SQL_PATH, "r") as f:
            return f.read()

    def test_ksqldb_sql_file_exists_and_is_readable(self):
        """Test that the ksqlDB SQL file exists and can be read."""
        assert os.path.exists(KSQLDB_SQL_PATH), (
            f"ksqlDB SQL file not found at {KSQLDB_SQL_PATH}"
        )
        content = self._read_sql()
        assert len(content) > 0, "SQL file must not be empty"

    def test_sql_contains_create_stream_statement(self):
        """Test that the SQL file contains a CREATE STREAM statement."""
        content = self._read_sql().upper()
        assert "CREATE STREAM" in content, (
            "SQL must contain a CREATE STREAM statement for order event ingestion"
        )

    def test_sql_contains_create_table_with_windowed_aggregation(self):
        """Test that the SQL file contains a CREATE TABLE with windowed aggregation."""
        content = self._read_sql().upper()
        assert "CREATE TABLE" in content, (
            "SQL must contain a CREATE TABLE statement"
        )
        # Check for windowed aggregation keywords
        has_window = (
            "TUMBLING" in content
            or "HOPPING" in content
            or "SESSION" in content
            or "WINDOW" in content
        )
        assert has_window, (
            "SQL must contain a windowed aggregation (TUMBLING, HOPPING, or SESSION window)"
        )

    def test_sql_contains_join_query(self):
        """Test that the SQL file contains a JOIN query."""
        content = self._read_sql().upper()
        has_join = "JOIN" in content
        assert has_join, (
            "SQL must contain a JOIN query for stream-stream or stream-table joins"
        )

    def test_sql_has_proper_topic_references(self):
        """Test that the SQL file references Kafka topics correctly."""
        content = self._read_sql()
        # Check for KAFKA_TOPIC property in WITH clauses
        upper_content = content.upper()
        assert "KAFKA_TOPIC" in upper_content, (
            "SQL must reference KAFKA_TOPIC in WITH clauses"
        )
        assert "VALUE_FORMAT" in upper_content, (
            "SQL must specify VALUE_FORMAT (e.g., 'AVRO') in WITH clauses"
        )
