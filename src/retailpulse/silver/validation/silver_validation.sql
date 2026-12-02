-- RetailPulse Silver validation queries
-- Run in the DEV SQL editor after the DEV Lakeflow pipeline succeeds.

-- 1. Compare Bronze and Silver row counts for all nine Neon datasets.
SELECT 'customers' AS source_table,
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.customers) AS bronze_rows,
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.customers) AS silver_rows
UNION ALL
SELECT 'products',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.products),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.products)
UNION ALL
SELECT 'sellers',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.sellers),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.sellers)
UNION ALL
SELECT 'category_translation',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.category_translation),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.category_translation)
UNION ALL
SELECT 'geolocation',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.geolocation),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.geolocation)
UNION ALL
SELECT 'orders',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.orders),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.orders)
UNION ALL
SELECT 'order_items',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.order_items),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.order_items)
UNION ALL
SELECT 'order_payments',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.order_payments),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.order_payments)
UNION ALL
SELECT 'order_reviews',
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.order_reviews),
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.order_reviews)
ORDER BY source_table;

-- 2. Neon quarantine counts by table and failed rule.
SELECT
    source_table,
    violation_code,
    COUNT(*) AS quarantined_rows
FROM (
    SELECT source_table, EXPLODE(violation_codes) AS violation_code
    FROM retail_pulse_dev.ops.silver_quarantine_neon
)
GROUP BY source_table, violation_code
ORDER BY source_table, violation_code;

-- 3. Kafka Silver event counts by event type.
SELECT 'order_events' AS silver_table, event_type, COUNT(*) AS event_count
FROM retail_pulse_dev.silver.order_events
GROUP BY event_type
UNION ALL
SELECT 'inventory_events', event_type, COUNT(*)
FROM retail_pulse_dev.silver.inventory_events
GROUP BY event_type
UNION ALL
SELECT 'shipment_events', event_type, COUNT(*)
FROM retail_pulse_dev.silver.shipment_events
GROUP BY event_type
UNION ALL
SELECT 'customer_activity_events', event_type, COUNT(*)
FROM retail_pulse_dev.silver.customer_activity_events
GROUP BY event_type
ORDER BY silver_table, event_type;

-- 4. Kafka quarantine counts by source table and failed rule.
SELECT
    source_table,
    violation_code,
    COUNT(*) AS quarantined_events
FROM (
    SELECT source_table, EXPLODE(violation_codes) AS violation_code
    FROM retail_pulse_dev.ops.silver_quarantine_kafka
)
GROUP BY source_table, violation_code
ORDER BY source_table, violation_code;

-- 5. Ensure successfully published Kafka events have parseable business time.
SELECT 'order_events' AS silver_table, COUNT(*) AS invalid_event_time_rows
FROM retail_pulse_dev.silver.order_events
WHERE event_time IS NULL
UNION ALL
SELECT 'inventory_events', COUNT(*)
FROM retail_pulse_dev.silver.inventory_events
WHERE event_time IS NULL
UNION ALL
SELECT 'shipment_events', COUNT(*)
FROM retail_pulse_dev.silver.shipment_events
WHERE event_time IS NULL
UNION ALL
SELECT 'customer_activity_events', COUNT(*)
FROM retail_pulse_dev.silver.customer_activity_events
WHERE event_time IS NULL;