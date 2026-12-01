# Databricks notebook source
# ============================================================
# RetailPulse - Ops Metadata Initialization
# Purpose:
#   1. Detect DEV / QA / PROD from the workspace catalog
#   2. Verify Bronze and Ops schemas
#   3. Create shared Delta metadata tables
#   4. Register the nine Neon PostgreSQL Bronze sources
#
# This is a one-time, idempotent setup script per workspace.
# Source systems are not modified.
# Kafka can be registered later using the same generic tables.
# ============================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType,
)

# ------------------------------------------------------------
# 1. AUTOMATIC ENVIRONMENT DETECTION
# ------------------------------------------------------------

ENVIRONMENT_CONFIG = {
    "dev": {
        "catalog": "retail_pulse_dev",
        "sample_percentage": 10,
    },
    "qa": {
        "catalog": "retail_pulse_qa",
        "sample_percentage": 30,
    },
    "prod": {
        "catalog": "retail_pulse",
        "sample_percentage": 100,
    },
}

available_catalogs = {
    str(row[0]).lower()
    for row in spark.sql("SHOW CATALOGS").collect()
}

matched_environments = [
    (env, config)
    for env, config in ENVIRONMENT_CONFIG.items()
    if config["catalog"] in available_catalogs
]

if len(matched_environments) != 1:
    raise RuntimeError(
        "Could not uniquely detect the RetailPulse environment. "
        f"Expected exactly one of "
        f"{[v['catalog'] for v in ENVIRONMENT_CONFIG.values()]}; "
        f"found {[item[1]['catalog'] for item in matched_environments]}."
    )

environment, config = matched_environments[0]
catalog_name = config["catalog"]
bronze_schema = "bronze"
ops_schema = "ops"
sample_percentage = config["sample_percentage"]

BRONZE = f"`{catalog_name}`.`{bronze_schema}`"
OPS = f"`{catalog_name}`.`{ops_schema}`"

spark.conf.set("spark.sql.session.timeZone", "UTC")

print("=" * 64)
print("RETAILPULSE OPS METADATA INITIALIZATION")
print("=" * 64)
print(f"Detected environment : {environment}")
print(f"Catalog              : {catalog_name}")
print(f"Bronze schema        : {bronze_schema}")
print(f"Ops schema            : {ops_schema}")
print(f"Sampling percentage  : {sample_percentage}%")

# ------------------------------------------------------------
# 2. VERIFY REQUIRED SCHEMAS
# ------------------------------------------------------------

actual_schemas = {
    str(row[0]).lower()
    for row in spark.sql(
        f"SHOW SCHEMAS IN `{catalog_name}`"
    ).collect()
}

missing_schemas = {bronze_schema, ops_schema} - actual_schemas

if missing_schemas:
    raise RuntimeError(
        f"Required schemas are missing in {catalog_name}: "
        f"{sorted(missing_schemas)}. Run environment initialization first."
    )

print("PASS: Bronze and Ops schemas are available.")

# ------------------------------------------------------------
# 3. CREATE SHARED DELTA METADATA TABLES
#
# These table structures are source-agnostic. The registry and
# audit tables can hold both Neon table and Kafka topic records.
# This initialization registers Neon only; Kafka is added later.
# ------------------------------------------------------------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OPS}.ingestion_table_registry (
    environment STRING,
    source_system STRING,
    source_schema STRING,
    source_table STRING,
    target_table STRING,
    primary_key_columns STRING,
    load_strategy STRING,
    watermark_expression STRING,
    lookback_hours INT,
    snapshot_interval_hours INT,
    is_active BOOLEAN,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OPS}.ingestion_watermarks (
    environment STRING,
    source_table STRING,
    target_table STRING,
    watermark_expression STRING,
    last_successful_watermark TIMESTAMP,
    last_successful_run_id STRING,
    last_success_at TIMESTAMP,
    last_snapshot_at TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OPS}.ingestion_run_audit (
    run_id STRING,
    environment STRING,
    source_system STRING,
    source_table STRING,
    target_table STRING,
    load_type STRING,
    run_started_at TIMESTAMP,
    run_completed_at TIMESTAMP,
    status STRING,
    watermark_before TIMESTAMP,
    watermark_after TIMESTAMP,
    source_rows_read BIGINT,
    rows_after_sampling BIGINT,
    rows_inserted BIGINT,
    error_message STRING
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OPS}.sample_membership (
    environment STRING,
    order_id STRING,
    sample_bucket INT,
    sample_percentage INT,
    sample_version STRING,
    first_seen_at TIMESTAMP,
    last_seen_at TIMESTAMP
)
USING DELTA
""")

metadata_tables = [
    "ingestion_table_registry",
    "ingestion_watermarks",
    "ingestion_run_audit",
    "sample_membership",
]

print("PASS: Four Ops Delta metadata tables created or verified.")

# ------------------------------------------------------------
# 4. REGISTER NINE NEON SOURCE TABLES
# ------------------------------------------------------------

# Incremental strategy notes:
# - orders: order_purchase_timestamp
# - order_reviews: review_creation_date
# - related entities/children: join through newly observed orders
# - category_translation and geolocation: daily reference snapshots
#
# A 48-hour lookback is a practical overlap, not a guarantee for
# arbitrarily backdated inserts. Reconciliation will be required.

NEON_SOURCES = [
    {
        "table": "orders",
        "primary_keys": "order_id",
        "strategy": "TIMESTAMP_INCREMENTAL",
        "watermark": "order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "customers",
        "primary_keys": "customer_id",
        "strategy": "ORDER_WINDOW",
        "watermark": "orders.order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "products",
        "primary_keys": "product_id",
        "strategy": "ORDER_WINDOW",
        "watermark": "orders.order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "sellers",
        "primary_keys": "seller_id",
        "strategy": "ORDER_WINDOW",
        "watermark": "orders.order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "order_items",
        "primary_keys": "order_id,order_item_id",
        "strategy": "ORDER_WINDOW",
        "watermark": "orders.order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "order_payments",
        "primary_keys": "order_id,payment_sequential",
        "strategy": "ORDER_WINDOW",
        "watermark": "orders.order_purchase_timestamp",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "order_reviews",
        "primary_keys": "review_id,order_id",
        "strategy": "TIMESTAMP_INCREMENTAL",
        "watermark": "review_creation_date",
        "lookback_hours": 48,
        "snapshot_hours": 0,
    },
    {
        "table": "category_translation",
        "primary_keys": "product_category_name",
        "strategy": "DAILY_SNAPSHOT",
        "watermark": None,
        "lookback_hours": 0,
        "snapshot_hours": 24,
    },
    {
        "table": "geolocation",
        "primary_keys": "geolocation_id",
        "strategy": "DAILY_SNAPSHOT",
        "watermark": None,
        "lookback_hours": 0,
        "snapshot_hours": 24,
    },
]

registry_schema = StructType([
    StructField("environment", StringType(), False),
    StructField("source_system", StringType(), False),
    StructField("source_schema", StringType(), False),
    StructField("source_table", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("primary_key_columns", StringType(), True),
    StructField("load_strategy", StringType(), False),
    StructField("watermark_expression", StringType(), True),
    StructField("lookback_hours", IntegerType(), False),
    StructField("snapshot_interval_hours", IntegerType(), False),
    StructField("is_active", BooleanType(), False),
])

registry_rows = [
    (
        environment,
        "neon_postgres",
        "olist",
        item["table"],
        item["table"],
        item["primary_keys"],
        item["strategy"],
        item["watermark"],
        item["lookback_hours"],
        item["snapshot_hours"],
        True,
    )
    for item in NEON_SOURCES
]

registry_df = spark.createDataFrame(
    registry_rows,
    schema=registry_schema,
)
registry_df.createOrReplaceTempView("neon_registry_source")

spark.sql(f"""
MERGE INTO {OPS}.ingestion_table_registry AS target
USING neon_registry_source AS source
ON target.environment = source.environment
AND target.source_system = source.source_system
AND target.source_table = source.source_table

WHEN MATCHED THEN UPDATE SET
    target.source_schema = source.source_schema,
    target.target_table = source.target_table,
    target.primary_key_columns = source.primary_key_columns,
    target.load_strategy = source.load_strategy,
    target.watermark_expression = source.watermark_expression,
    target.lookback_hours = source.lookback_hours,
    target.snapshot_interval_hours = source.snapshot_interval_hours,
    target.is_active = source.is_active,
    target.updated_at = current_timestamp()

WHEN NOT MATCHED THEN INSERT (
    environment,
    source_system,
    source_schema,
    source_table,
    target_table,
    primary_key_columns,
    load_strategy,
    watermark_expression,
    lookback_hours,
    snapshot_interval_hours,
    is_active,
    created_at,
    updated_at
)
VALUES (
    source.environment,
    source.source_system,
    source.source_schema,
    source.source_table,
    source.target_table,
    source.primary_key_columns,
    source.load_strategy,
    source.watermark_expression,
    source.lookback_hours,
    source.snapshot_interval_hours,
    source.is_active,
    current_timestamp(),
    current_timestamp()
)
""")

# ------------------------------------------------------------
# 5. INITIALIZE WATERMARK STATE FOR NINE NEON TABLES
# ------------------------------------------------------------

spark.sql(f"""
MERGE INTO {OPS}.ingestion_watermarks AS target
USING (
    SELECT
        environment,
        source_table,
        target_table,
        watermark_expression
    FROM {OPS}.ingestion_table_registry
    WHERE environment = '{environment}'
      AND source_system = 'neon_postgres'
      AND is_active = true
) AS source
ON target.environment = source.environment
AND target.source_table = source.source_table

WHEN NOT MATCHED THEN INSERT (
    environment,
    source_table,
    target_table,
    watermark_expression,
    last_successful_watermark,
    last_successful_run_id,
    last_success_at,
    last_snapshot_at,
    updated_at
)
VALUES (
    source.environment,
    source.source_table,
    source.target_table,
    source.watermark_expression,
    NULL,
    NULL,
    NULL,
    NULL,
    current_timestamp()
)
""")

# ------------------------------------------------------------
# 6. VALIDATE INITIALIZATION
# ------------------------------------------------------------

registered_count = spark.sql(f"""
SELECT COUNT(*)
FROM {OPS}.ingestion_table_registry
WHERE environment = '{environment}'
  AND source_system = 'neon_postgres'
  AND is_active = true
""").first()[0]

watermark_count = spark.sql(f"""
SELECT COUNT(*)
FROM {OPS}.ingestion_watermarks w
INNER JOIN {OPS}.ingestion_table_registry r
    ON w.environment = r.environment
   AND w.source_table = r.source_table
WHERE w.environment = '{environment}'
  AND r.source_system = 'neon_postgres'
  AND r.is_active = true
""").first()[0]

if registered_count != 9 or watermark_count != 9:
    raise RuntimeError(
        "Ops initialization validation failed. "
        f"Registered Neon sources={registered_count}; "
        f"watermark records={watermark_count}. Expected 9 each."
    )

print("=" * 64)
print("RETAILPULSE OPS INITIALIZATION SUCCESSFUL")
print("=" * 64)
print(f"Environment              : {environment}")
print(f"Catalog                  : {catalog_name}")
print(f"Ops metadata tables      : {len(metadata_tables)}")
print(f"Registered Neon sources : {registered_count}")
print(f"Neon watermark records  : {watermark_count}")
print("Kafka source registration: Deferred until Kafka ingestion.")

print("\nOps metadata table inventory:")
display(
    spark.sql(f"""
        SHOW TABLES IN {OPS}
    """)
)

print("\nNeon source registry:")
display(
    spark.sql(f"""
        SELECT
            source_system,
            source_schema,
            source_table,
            target_table,
            primary_key_columns,
            load_strategy,
            watermark_expression,
            lookback_hours,
            snapshot_interval_hours,
            is_active
        FROM {OPS}.ingestion_table_registry
        WHERE environment = '{environment}'
          AND source_system = 'neon_postgres'
        ORDER BY source_table
    """)
)