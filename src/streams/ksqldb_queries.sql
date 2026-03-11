-- =============================================================================
-- ksqlDB Streaming SQL — Order Event Processing
-- =============================================================================
-- This file defines the ksqlDB objects that power real-time streaming
-- analytics on top of Confluent Platform.
--
-- Prerequisites:
--   1. Kafka topic `orders.raw` exists and is populated by the OrderProducer.
--   2. Kafka topic `customers` exists with customer enrichment data.
--   3. Schema Registry is running and schemas are registered.
-- =============================================================================


-- ---------------------------------------------------------------------------
-- 1. RAW ORDER EVENTS STREAM
-- ---------------------------------------------------------------------------
-- Creates a ksqlDB STREAM backed by the `orders.raw` Kafka topic.
-- Each message is an Avro-serialised OrderEvent produced by the Python
-- producer.  The stream allows us to query, filter, and transform the
-- continuous flow of order events in real time.
-- ---------------------------------------------------------------------------

CREATE STREAM IF NOT EXISTS orders_raw (
    order_id    VARCHAR KEY,
    customer_id VARCHAR,
    product     VARCHAR,
    quantity    INT,
    price       DOUBLE,
    `timestamp` BIGINT,
    status      VARCHAR,
    shipping_address VARCHAR
) WITH (
    KAFKA_TOPIC  = 'orders.raw',
    VALUE_FORMAT = 'AVRO',
    TIMESTAMP    = '`timestamp`'
);


-- ---------------------------------------------------------------------------
-- 2. CUSTOMER ENRICHMENT TABLE
-- ---------------------------------------------------------------------------
-- A ksqlDB TABLE backed by a compacted topic containing the latest state
-- for each customer.  Used as the right side of stream-table joins.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS customers (
    customer_id    VARCHAR PRIMARY KEY,
    customer_name  VARCHAR,
    email          VARCHAR,
    tier           VARCHAR,
    country        VARCHAR,
    registered_at  BIGINT
) WITH (
    KAFKA_TOPIC  = 'customers',
    VALUE_FORMAT = 'AVRO'
);


-- ---------------------------------------------------------------------------
-- 3. ORDER AGGREGATIONS BY CUSTOMER (Windowed Table)
-- ---------------------------------------------------------------------------
-- Counts orders and sums revenue per customer over a 1-hour TUMBLING
-- window.  This is useful for dashboards and rate-limiting checks
-- (e.g. fraud detection — "has this customer placed 50 orders in an hour?").
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS customer_order_metrics
WITH (KAFKA_TOPIC = 'analytics.customer_order_metrics', VALUE_FORMAT = 'AVRO') AS
SELECT
    customer_id,
    COUNT(*)                      AS order_count,
    SUM(quantity)                 AS total_units,
    SUM(price * quantity)         AS total_revenue,
    WINDOWSTART                   AS window_start,
    WINDOWEND                     AS window_end
FROM orders_raw
WINDOW TUMBLING (SIZE 1 HOUR)
GROUP BY customer_id
EMIT CHANGES;


-- ---------------------------------------------------------------------------
-- 4. PRODUCT SALES METRICS (Tumbling Window)
-- ---------------------------------------------------------------------------
-- Aggregates sales metrics per product over 15-minute tumbling windows.
-- Enables near-real-time monitoring of trending products, inventory
-- pressure, and revenue contribution.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS product_sales_metrics
WITH (KAFKA_TOPIC = 'analytics.product_sales_metrics', VALUE_FORMAT = 'AVRO') AS
SELECT
    product,
    COUNT(*)                      AS orders_placed,
    SUM(quantity)                 AS units_sold,
    SUM(price * quantity)         AS revenue,
    MIN(price)                    AS min_price,
    MAX(price)                    AS max_price,
    WINDOWSTART                   AS window_start,
    WINDOWEND                     AS window_end
FROM orders_raw
WINDOW TUMBLING (SIZE 15 MINUTES)
GROUP BY product
EMIT CHANGES;


-- ---------------------------------------------------------------------------
-- 5. HIGH-VALUE ORDER ALERTS
-- ---------------------------------------------------------------------------
-- A derived stream that filters orders whose total value (price * quantity)
-- exceeds GBP 1 000.  Downstream consumers or connectors can pick up
-- these alerts for Slack/PagerDuty notifications or fraud review queues.
-- ---------------------------------------------------------------------------

CREATE STREAM IF NOT EXISTS high_value_order_alerts
WITH (KAFKA_TOPIC = 'alerts.high_value_orders', VALUE_FORMAT = 'AVRO') AS
SELECT
    order_id,
    customer_id,
    product,
    quantity,
    price,
    (price * quantity)            AS total_value,
    status,
    `timestamp`
FROM orders_raw
WHERE (price * quantity) > 1000.0
EMIT CHANGES;


-- ---------------------------------------------------------------------------
-- 6. ENRICHED ORDERS (Stream-Table Join)
-- ---------------------------------------------------------------------------
-- Joins the raw order stream with the customer enrichment table to
-- produce a new stream that includes customer name, email, tier, and
-- country alongside every order event.  This enriched stream is the
-- source for the MongoDB and S3 sink connectors.
-- ---------------------------------------------------------------------------

CREATE STREAM IF NOT EXISTS orders_enriched
WITH (KAFKA_TOPIC = 'orders.enriched', VALUE_FORMAT = 'AVRO') AS
SELECT
    o.order_id                    AS order_id,
    o.customer_id                 AS customer_id,
    c.customer_name               AS customer_name,
    c.email                       AS customer_email,
    c.tier                        AS customer_tier,
    c.country                     AS customer_country,
    o.product                     AS product,
    o.quantity                    AS quantity,
    o.price                       AS price,
    (o.price * o.quantity)        AS total_value,
    o.status                      AS status,
    o.shipping_address            AS shipping_address,
    o.`timestamp`                 AS order_timestamp
FROM orders_raw o
LEFT JOIN customers c ON o.customer_id = c.customer_id
EMIT CHANGES;
