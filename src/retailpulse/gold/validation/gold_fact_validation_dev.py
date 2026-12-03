-- RetailPulse Gold complete validation - DEV
-- Run after the full Gold pipeline update succeeds.

-- 1) Registry contains exactly 13 Gold datasets and all are implemented.
SELECT COUNT(*) AS registry_rows, COUNT(DISTINCT dataset_name) AS unique_dataset_names,
       SUM(CASE WHEN implementation_status = 'IMPLEMENTED' THEN 1 ELSE 0 END) AS implemented_definitions
FROM retail_pulse_dev.ops.gold_dataset_registry;

-- 2) Current table inventory and dynamically collected profile.
SELECT dataset_name, dataset_role, lakeflow_dataset_type, grain_definition,
       implementation_status, record_count, column_count,
       latest_business_timestamp, latest_source_ingest_at
FROM retail_pulse_dev.ops.gold_dataset_registry
ORDER BY dataset_role, dataset_name;

-- 3) Dimension key uniqueness.
SELECT 'dim_customer' AS table_name, COUNT(*) AS rows, COUNT(DISTINCT customer_sk) AS unique_sk, COUNT(DISTINCT customer_id) AS unique_bk FROM retail_pulse_dev.gold.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*), COUNT(DISTINCT product_sk), COUNT(DISTINCT product_id) FROM retail_pulse_dev.gold.dim_product
UNION ALL SELECT 'dim_seller', COUNT(*), COUNT(DISTINCT seller_sk), COUNT(DISTINCT seller_id) FROM retail_pulse_dev.gold.dim_seller
UNION ALL SELECT 'dim_geography', COUNT(*), COUNT(DISTINCT geography_sk), COUNT(DISTINCT geolocation_zip_code_prefix) FROM retail_pulse_dev.gold.dim_geography
UNION ALL SELECT 'dim_date', COUNT(*), COUNT(DISTINCT date_key), COUNT(DISTINCT full_date) FROM retail_pulse_dev.gold.dim_date;

-- 4) Neon fact grain uniqueness.
SELECT order_id, COUNT(*) AS rows_per_order FROM retail_pulse_dev.gold.fact_orders GROUP BY order_id HAVING COUNT(*) > 1;
SELECT order_id, order_item_id, COUNT(*) AS duplicate_rows FROM retail_pulse_dev.gold.fact_order_items GROUP BY order_id, order_item_id HAVING COUNT(*) > 1;
SELECT order_id, payment_sequential, COUNT(*) AS duplicate_rows FROM retail_pulse_dev.gold.fact_payments GROUP BY order_id, payment_sequential HAVING COUNT(*) > 1;
SELECT review_id, order_id, COUNT(*) AS duplicate_rows FROM retail_pulse_dev.gold.fact_reviews GROUP BY review_id, order_id HAVING COUNT(*) > 1;

-- 5) Kafka physical record uniqueness; semantic event_id duplicates are separately measured.
SELECT 'fact_order_events' AS table_name, COUNT(*) AS records, COUNT(DISTINCT kafka_record_key) AS unique_kafka_records, COUNT(DISTINCT event_id) AS unique_event_ids FROM retail_pulse_dev.gold.fact_order_events
UNION ALL SELECT 'fact_inventory_events', COUNT(*), COUNT(DISTINCT kafka_record_key), COUNT(DISTINCT event_id) FROM retail_pulse_dev.gold.fact_inventory_events
UNION ALL SELECT 'fact_shipment_events', COUNT(*), COUNT(DISTINCT kafka_record_key), COUNT(DISTINCT event_id) FROM retail_pulse_dev.gold.fact_shipment_events
UNION ALL SELECT 'fact_customer_activity', COUNT(*), COUNT(DISTINCT kafka_record_key), COUNT(DISTINCT event_id) FROM retail_pulse_dev.gold.fact_customer_activity;

-- 6) Source reconciliation: Gold order-header count vs Silver.
SELECT (SELECT COUNT(DISTINCT order_id) FROM retail_pulse_dev.silver.orders) AS silver_orders,
       (SELECT COUNT(*) FROM retail_pulse_dev.gold.fact_orders) AS gold_orders;

-- 7) Source reconciliation: item and payment measures are kept at their own grains.
SELECT 'item_price_total' AS metric,
       (SELECT SUM(price) FROM retail_pulse_dev.silver.order_items) AS silver_value,
       (SELECT SUM(price) FROM retail_pulse_dev.gold.fact_order_items) AS gold_value
UNION ALL SELECT 'freight_total',
       (SELECT SUM(freight_value) FROM retail_pulse_dev.silver.order_items),
       (SELECT SUM(freight_value) FROM retail_pulse_dev.gold.fact_order_items)
UNION ALL SELECT 'payment_total',
       (SELECT SUM(payment_value) FROM retail_pulse_dev.silver.order_payments),
       (SELECT SUM(payment_value) FROM retail_pulse_dev.gold.fact_payments);

-- 8) Order-level totals: independent aggregates, never item x payment raw join.
SELECT SUM(item_price_total) AS item_price_total, SUM(freight_total) AS freight_total,
       SUM(gross_item_value) AS gross_item_value, SUM(payment_total) AS payment_total
FROM retail_pulse_dev.gold.fact_orders;

-- 9) Simulated Kafka records must remain separately identifiable.
SELECT 'orders' AS dataset, is_simulated, COUNT(*) AS event_count FROM retail_pulse_dev.gold.fact_order_events GROUP BY is_simulated
UNION ALL SELECT 'inventory', is_simulated, COUNT(*) FROM retail_pulse_dev.gold.fact_inventory_events GROUP BY is_simulated
UNION ALL SELECT 'shipments', is_simulated, COUNT(*) FROM retail_pulse_dev.gold.fact_shipment_events GROUP BY is_simulated
UNION ALL SELECT 'customer_activity', is_simulated, COUNT(*) FROM retail_pulse_dev.gold.fact_customer_activity GROUP BY is_simulated
ORDER BY dataset, is_simulated;

-- 10) Fact rows with unresolved optional dimension matches (inspect, do not silently drop).
SELECT COUNT_IF(customer_sk IS NULL) AS customer_unresolved FROM retail_pulse_dev.gold.fact_orders;
SELECT COUNT_IF(product_sk IS NULL) AS product_unresolved, COUNT_IF(seller_sk IS NULL) AS seller_unresolved FROM retail_pulse_dev.gold.fact_order_items;
SELECT COUNT_IF(customer_sk IS NULL) AS customer_unresolved, COUNT_IF(product_sk IS NULL) AS product_unresolved FROM retail_pulse_dev.gold.fact_customer_activity;