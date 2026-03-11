# Confluent Kafka Platform POC

An end-to-end event-driven order processing platform built on Confluent Kafka, demonstrating enterprise-grade streaming architecture with Schema Registry, ksqlDB, Kafka Connect, and full observability.

## Architecture

```
                            +-------------------+
                            | Confluent Control  |
                            |      Center        |
                            |    (port 9021)     |
                            +--------+----------+
                                     |  monitors
                                     v
+-------------+    +--------+    +----------+    +-----------------+
|  Order      |--->| Kafka  |--->| ksqlDB   |--->| Enriched Stream |
|  Producer   |    | Broker |    | Server   |    | (real-time SQL) |
| (Avro)      |    | :9092  |    | :8088    |    +-----------------+
+-------------+    +---+----+    +----------+
                       |
                       |    +------------------+
                       +--->| Schema Registry  |
                       |    | :8081            |
                       |    | (Avro schemas)   |
                       |    +------------------+
                       |
                       |    +------------------+     +----------+
                       +--->| Kafka Connect    |---->| S3 Sink  |
                            | :8083            |     | (Parquet)|
                            |                  |     +----------+
                            |                  |
                            |                  |     +----------+
                            |                  |---->| MongoDB  |
                            +------------------+     | Sink     |
                                                     +----------+
                                   ^
                                   |
                            +------+-------+
                            | JDBC Source   |
                            | Connector    |
                            | (CDC ingest) |
                            +--------------+
```

## Tech Stack

| Component | Version | Purpose |
|-----------|---------|---------|
| Apache Kafka (Confluent) | 7.7.0 | Event streaming backbone |
| Schema Registry | 7.7.0 | Avro schema management and evolution |
| ksqlDB | 7.7.0 | Real-time stream processing with SQL |
| Kafka Connect | 7.7.0 | Source and sink connectors |
| Confluent Control Center | 7.7.0 | Monitoring and management UI |
| Zookeeper | 7.7.0 | Cluster coordination |
| Python confluent-kafka | 2.6.1 | Producer/Consumer client |
| Prometheus | - | Metrics collection |
| Grafana | - | Metrics visualization |

## Project Structure

```
confluent-kafka-platform-poc/
├── docker-compose.yml          # Full Confluent Platform stack
├── requirements.txt            # Python dependencies
├── .env.example                # Environment variable template
├── .gitignore
├── README.md
├── src/
│   ├── producers/
│   │   └── order_producer.py   # Avro-serialized order producer
│   ├── consumers/
│   │   └── order_consumer.py   # Avro-deserialized order consumer
│   ├── schemas/
│   │   ├── schema_manager.py   # Schema Registry client wrapper
│   │   ├── order_v1.avsc       # Order schema V1
│   │   └── order_v2.avsc       # Order schema V2 (backward compatible)
│   ├── connectors/
│   │   ├── jdbc_source_connector.json
│   │   ├── s3_sink_connector.json
│   │   └── mongodb_sink_connector.json
│   ├── ksqldb/
│   │   └── queries.sql         # ksqlDB stream/table definitions
│   └── monitoring/
│       ├── health_check.py     # Cluster health monitoring
│       └── grafana_dashboard.json
└── tests/
    ├── conftest.py             # Shared test fixtures
    ├── test_producer.py        # Producer unit tests
    ├── test_consumer.py        # Consumer unit tests
    ├── test_schema_registry.py # Schema validation tests
    ├── test_health_check.py    # Health check tests
    ├── test_ksqldb.py          # ksqlDB SQL validation
    └── test_connectors.py      # Connector config validation
```

## Quick Start

### 1. Start the Confluent Platform

```bash
docker-compose up -d
```

Wait for all services to be healthy (this may take 1-2 minutes):

```bash
docker-compose ps
```

### 2. Access the Control Center

Open [http://localhost:9021](http://localhost:9021) in your browser to view the Confluent Control Center dashboard.

### 3. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment

```bash
cp .env.example .env
# Edit .env with your configuration if needed
```

### 5. Run the Producer

```bash
python -m src.producers.order_producer
```

### 6. Run the Consumer

```bash
python -m src.consumers.order_consumer
```

## Components

### Schema Registry

Manages Avro schemas with full compatibility enforcement:

- **V1 Schema** (`order_v1.avsc`): Base order schema with core fields (order_id, customer_id, product, quantity, price, status)
- **V2 Schema** (`order_v2.avsc`): Backward-compatible evolution adding `shipping_address` with a default value
- Compatibility mode: BACKWARD (default) -- consumers using V1 can read V2 data

### ksqlDB

Real-time stream processing using SQL syntax:

- **ORDERS_STREAM**: Ingests raw order events from the `orders` topic
- **ORDER_STATS**: Windowed aggregation table computing order metrics per time window
- **ENRICHED_ORDERS**: Stream-table join enriching orders with customer data

### Kafka Connect

Managed connectors for data integration:

- **JDBC Source Connector**: Ingests data from relational databases via CDC
- **S3 Sink Connector**: Archives order events to S3 in Parquet format for data lake consumption
- **MongoDB Sink Connector**: Materializes enriched orders into MongoDB for low-latency reads

All connectors use Avro format with Schema Registry integration and configurable error tolerance.

### Monitoring

- **Health Check Module**: Programmatic broker health, consumer lag, and schema registry status checks
- **Grafana Dashboard**: Pre-built dashboard with panels for broker request rate, consumer lag, schema registry requests, producer throughput, and under-replicated partitions
- **Confluent Control Center**: Full cluster monitoring UI at port 9021

## Testing

Run the full test suite:

```bash
pytest tests/ -v
```

Run with coverage report:

```bash
pytest tests/ -v --cov=src --cov-report=html
```

### Test Categories

| Test File | What It Validates |
|-----------|------------------|
| `test_producer.py` | Producer initialization, Avro serialization, delivery callbacks, error handling |
| `test_consumer.py` | Consumer group management, deserialization, rebalance callbacks, graceful shutdown |
| `test_schema_registry.py` | Schema registration, compatibility checks, Avro JSON structure validation |
| `test_health_check.py` | Broker health, consumer lag monitoring, cluster metadata retrieval |
| `test_ksqldb.py` | SQL file validation -- streams, tables, joins, topic references |
| `test_connectors.py` | Connector JSON validity, required fields, error tolerance, Avro converter config |

## Ports Reference

| Service | Port | URL |
|---------|------|-----|
| Kafka Broker | 9092 | `localhost:9092` |
| Kafka Broker (internal) | 29092 | `broker:29092` |
| Zookeeper | 2181 | `localhost:2181` |
| Schema Registry | 8081 | `http://localhost:8081` |
| Kafka Connect | 8083 | `http://localhost:8083` |
| ksqlDB | 8088 | `http://localhost:8088` |
| Control Center | 9021 | `http://localhost:9021` |

## Author

**Nithisha Korukanti**
