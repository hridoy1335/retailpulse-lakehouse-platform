# RetailPulse Silver Layer - Implementation Package

This package contains the first complete Silver implementation for the existing RetailPulse Lakeflow pipeline.

## Scope

- 9 Neon-derived Silver Materialized Views.
- 4 Kafka-derived Silver Streaming Tables.
- 2 centralized Ops quarantine datasets:
  - `<catalog>.ops.silver_quarantine_neon` (Materialized View)
  - `<catalog>.ops.silver_quarantine_kafka` (Streaming Table)
- Shared Python utility modules for quality rules, quarantine envelopes, Avro decoding, and Schema Registry access.
- Updated existing pipeline YAML. It keeps the pipeline catalog and default target schema unchanged (`bronze`). Silver and Ops outputs use fully-qualified table names.

## Repository paths

Copy these folders/files into the matching paths in your repository:

```text
resources/pipelines/retailpulse_lakehouse_pipeline.yml
src/retailpulse/silver/
  common/
    quality_rules.py 2
    transformations.py 3
    kafka_decoder.py 1
  neon/
    customers.py 10
    products.py 16
    sellers.py 17
    category_translation.py 9
    geolocation.py 11
    orders.py 15
    order_items.py 12
    order_payments.py 13
    order_reviews.py 14
  kafka/
    schema_registry.py 7
    order_events.py 6
    inventory_events.py 5
    shipment_events.py 8
    customer_activity_events.py 4
  ops/
    quarantine_neon.py 19
    quarantine_kafka.py 18
  validation/
    silver_validation.sql 20
```

## Important operating decisions

1. Bronze remains the raw source of truth. Silver does not write directly to tables from dataset-definition functions.
2. Critical row-level failures are excluded from Silver using `@dp.expect_all_or_drop` and routed to the appropriate Ops quarantine dataset using the same rule definitions.
3. Warnings use `@dp.expect_all`; they remain in Silver and are visible in Lakeflow quality metrics.
4. Neon source primary-key duplicate groups are excluded from Silver and routed to Neon quarantine.
5. Kafka uses Confluent wire-format decoding: one magic byte, four-byte schema ID, then Avro payload. The schema ID is pinned to the existing v1 mappings (100001-100004).
6. Kafka event IDs are not deduplicated in this initial implementation. First validate the duplicate profile across full DEV data; do not introduce unbounded state or an arbitrary watermark based on historical `event_time`.
7. `event_time` is parsed to a timestamp while its original string is preserved in `event_time_raw`. Kafka arrival time remains `kafka_timestamp`.
8. `total_amount_minor` and `unit_cost_minor` remain integer minor units. No currency conversion is applied in Silver.
9. Table property `pipelines.autoOptimize.managed=true` delegates table maintenance to Lakeflow. No manual `OPTIMIZE`, `VACUUM`, or partitioning is added. Geolocation starts with liquid clustering by ZIP prefix because it is the largest profiled Neon source.
10. No automatic quarantine retention expiry is configured yet. Review actual quarantine volume and replay requirements before setting a retention period.

## Schema Registry requirement

Each Kafka Silver module fetches the latest subject schema during source-module initialization and verifies it matches the expected schema ID. This prevents silently decoding records with a changed schema ID. Schema Registry requests use the already-provisioned environment secrets:

- `SCHEMA_REGISTRY_URL`
- `SCHEMA_REGISTRY_API_KEY`
- `SCHEMA_REGISTRY_API_SECRET`
- `SCHEMA_SUBJECT_ORDERS`
- `SCHEMA_SUBJECT_INVENTORY`
- `SCHEMA_SUBJECT_SHIPMENTS`
- `SCHEMA_SUBJECT_CUSTOMER_ACTIVITY`

This requires the serverless pipeline environment to reach Confluent Schema Registry. If your pipeline environment cannot make outbound HTTPS requests, export the four Avro schema JSON documents into version-controlled files and replace the runtime lookup with local schema loading before deployment.

## Quality-rule caution

The Orders sample already showed `event_type = 'order.lifecycle'` and `order_status = 'delivered'`. The Orders rule therefore checks that `event_type` is present, but does not incorrectly restrict it to order-status values such as `delivered` or assumed event enums.

Some checks intentionally warn rather than quarantine:

- optional product attributes and review comments may be null;
- order delivery timestamps may be null for in-progress or cancelled orders;
- geolocation points outside the expected Brazil range are flagged as warnings, not discarded, as long as they satisfy global coordinate bounds;
- nullable Kafka amount, customer, carrier, and review-like attributes remain optional.

## Deployment approach

1. Create `feat/silver-layer` from `develop`.
2. Copy the package files into the repository paths listed above.
3. Commit and push the branch.
4. Open a PR from `feat/silver-layer` to `develop` (not directly to `main`).
5. Wait for the existing CI validation to pass and merge via the normal branch flow.
6. Run the existing DEV Lakeflow pipeline only after CI passes.
7. Check the 9 Neon Silver datasets, 4 Kafka Silver datasets, and 2 Ops quarantine datasets in `retail_pulse_dev`.

Do not deploy QA or PROD until DEV has passed the validation checklist.

## First DEV validation checklist

```sql
-- Neon row counts. The difference between Bronze and Silver should be
-- explainable by critical-rule failures and duplicate source key groups.
SELECT 'customers' AS dataset,
       (SELECT COUNT(*) FROM retail_pulse_dev.bronze.customers) AS bronze_rows,
       (SELECT COUNT(*) FROM retail_pulse_dev.silver.customers) AS silver_rows;

-- Quarantine volume by source table and rule.
SELECT source_table, violation_code, COUNT(*) AS quarantined_rows
FROM (
  SELECT source_table, EXPLODE(violation_codes) AS violation_code
  FROM retail_pulse_dev.ops.silver_quarantine_neon
)
GROUP BY source_table, violation_code
ORDER BY source_table, violation_code;

-- Kafka Silver volume by topic.
SELECT kafka_topic, COUNT(*) AS silver_events
FROM retail_pulse_dev.silver.order_events
GROUP BY kafka_topic;
```

The last query is intentionally scoped to the Orders dataset; use the corresponding table for the other event types.