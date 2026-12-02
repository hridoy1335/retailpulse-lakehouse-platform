# Databricks notebook source
# ============================================================
# RetailPulse - Silver Orders
# Source: ${catalog}.bronze.orders
# Target: ${catalog}.silver.orders
# Type: Materialized View (batch-derived)
# ============================================================

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F

_conf_root = spark.conf.get("spark.retailpulse.source_root", "").strip()
_start = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd().resolve()
_search_roots = [Path(_conf_root)] if _conf_root else []
_search_roots += [_start, *_start.parents]
_source_root = None
for _base in _search_roots:
    for _candidate in (_base, _base / "src"):
        if (_candidate / "retailpulse" / "__init__.py").is_file():
            _source_root = _candidate
            break
    if _source_root is not None:
        break
if _source_root is None:
    raise ImportError(
        "Cannot locate the retailpulse package root. Set the pipeline configuration "
        "spark.retailpulse.source_root to the workspace directory that contains src/retailpulse."
    )
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))

from retailpulse.silver.common.quality_rules import (
    SILVER_TABLE_PROPERTIES,
    build_neon_quarantine,
)
from retailpulse.silver.common.transformations import (
    exclude_duplicate_key_groups,
    normalize_text_columns,
    with_raw_record_json,
)

ENVIRONMENT = spark.conf.get("spark.retailpulse.environment").strip().lower()
CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
BRONZE_SCHEMA = spark.conf.get("spark.retailpulse.bronze_schema", "bronze").strip().lower()
SILVER_SCHEMA = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
OPS_SCHEMA = spark.conf.get("spark.retailpulse.ops_schema", "ops").strip().lower()
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.orders"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.orders"

PRIMARY_KEY_COLUMNS = ['order_id']
BUSINESS_KEY_COLUMNS = ['order_id', 'customer_id']

HARD_RULES = {'order_id_required': 'order_id IS NOT NULL AND length(trim(order_id)) > 0', 'purchase_timestamp_required': 'order_purchase_timestamp IS NOT NULL'}
WARN_RULES = {'approval_after_purchase': 'order_approved_at IS NULL OR order_approved_at >= order_purchase_timestamp', 'carrier_after_approval': 'order_delivered_carrier_date IS NULL OR order_approved_at IS NULL OR order_delivered_carrier_date >= order_approved_at', 'delivery_after_carrier': 'order_delivered_customer_date IS NULL OR order_delivered_carrier_date IS NULL OR order_delivered_customer_date >= order_delivered_carrier_date', 'delivered_status_has_delivery_time': "order_status IS NULL OR order_status <> 'delivered' OR order_delivered_customer_date IS NOT NULL"}


def _prepared_source():
    df = with_raw_record_json(spark.read.table(BRONZE_TABLE))
    df = normalize_text_columns(
        df,
        columns=['order_id', 'customer_id', 'order_status'],
        lower_columns=['order_status'],
        upper_columns=[],
    )
    df = df.withColumn("order_purchase_timestamp", F.col("order_purchase_timestamp").cast("timestamp"))
    df = df.withColumn("order_approved_at", F.col("order_approved_at").cast("timestamp"))
    df = df.withColumn("order_delivered_carrier_date", F.col("order_delivered_carrier_date").cast("timestamp"))
    df = df.withColumn("order_delivered_customer_date", F.col("order_delivered_customer_date").cast("timestamp"))
    df = df.withColumn("order_estimated_delivery_date", F.col("order_estimated_delivery_date").cast("timestamp"))
    return df


@dp.materialized_view(
    name=SILVER_TABLE,
    comment='Cleaned order header data with status-aware timestamp quality checks. In-progress and cancelled orders may have missing delivery timestamps.',
    table_properties=SILVER_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_orders():
    """Publish only records passing critical row-level rules."""
    df = _prepared_source()
    return exclude_duplicate_key_groups(df, PRIMARY_KEY_COLUMNS).drop("_raw_record_json")


@dp.temporary_view(name="q_neon_orders")
def q_neon_orders():
    """Expose invalid source rows to the centralized Neon quarantine dataset."""
    df = _prepared_source()
    return build_neon_quarantine(
        df,
        environment=ENVIRONMENT,
        source_table="orders",
        source_id_columns=PRIMARY_KEY_COLUMNS,
        business_key_columns=BUSINESS_KEY_COLUMNS,
        hard_rules=HARD_RULES,
    )