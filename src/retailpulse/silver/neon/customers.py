# Databricks notebook source
# ============================================================
# RetailPulse - Silver Customers
# Source: ${catalog}.bronze.customers
# Target: ${catalog}.silver.customers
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
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.customers"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.customers"

PRIMARY_KEY_COLUMNS = ['customer_id']
BUSINESS_KEY_COLUMNS = ['customer_id', 'customer_unique_id']

HARD_RULES = {'customer_id_required': 'customer_id IS NOT NULL AND length(trim(customer_id)) > 0'}
WARN_RULES = {'customer_unique_id_present': 'customer_unique_id IS NOT NULL AND length(trim(customer_unique_id)) > 0', 'customer_zip_prefix_format': "customer_zip_code_prefix IS NULL OR CAST(customer_zip_code_prefix AS STRING) RLIKE '^[0-9]{5}$'", 'customer_state_format': 'customer_state IS NULL OR length(trim(customer_state)) = 2'}


def _prepared_source():
    df = with_raw_record_json(spark.read.table(BRONZE_TABLE))
    df = normalize_text_columns(
        df,
        columns=['customer_id', 'customer_unique_id', 'customer_zip_code_prefix', 'customer_city', 'customer_state'],
        lower_columns=['customer_city'],
        upper_columns=['customer_state'],
    )
    df = df.withColumn("customer_zip_code_prefix", F.col("customer_zip_code_prefix").cast("string"))
    return df


@dp.materialized_view(
    name=SILVER_TABLE,
    comment='Cleaned customer master data from Neon PostgreSQL. Optional attributes are retained when null.',
    table_properties=SILVER_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_customers():
    """Publish only records passing critical row-level rules."""
    df = _prepared_source()
    return exclude_duplicate_key_groups(df, PRIMARY_KEY_COLUMNS).drop("_raw_record_json")


@dp.temporary_view(name="q_neon_customers")
def q_neon_customers():
    """Expose invalid source rows to the centralized Neon quarantine dataset."""
    df = _prepared_source()
    return build_neon_quarantine(
        df,
        environment=ENVIRONMENT,
        source_table="customers",
        source_id_columns=PRIMARY_KEY_COLUMNS,
        business_key_columns=BUSINESS_KEY_COLUMNS,
        hard_rules=HARD_RULES,
    )