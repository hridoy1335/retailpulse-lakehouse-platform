# Databricks notebook source
# ============================================================
# RetailPulse - Silver Products
# Source: ${catalog}.bronze.products
# Target: ${catalog}.silver.products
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
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.products"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.products"

PRIMARY_KEY_COLUMNS = ['product_id']
BUSINESS_KEY_COLUMNS = ['product_id']

HARD_RULES = {'product_id_required': 'product_id IS NOT NULL AND length(trim(product_id)) > 0', 'product_weight_non_negative': 'product_weight_g IS NULL OR product_weight_g >= 0', 'product_length_non_negative': 'product_length_cm IS NULL OR product_length_cm >= 0', 'product_height_non_negative': 'product_height_cm IS NULL OR product_height_cm >= 0', 'product_width_non_negative': 'product_width_cm IS NULL OR product_width_cm >= 0'}
WARN_RULES = {'product_category_present': 'product_category_name IS NULL OR length(trim(product_category_name)) > 0', 'product_name_length_positive': 'product_name_length IS NULL OR product_name_length > 0', 'product_photos_qty_non_negative': 'product_photos_qty IS NULL OR product_photos_qty >= 0'}


def _prepared_source():
    df = with_raw_record_json(spark.read.table(BRONZE_TABLE))
    df = normalize_text_columns(
        df,
        columns=['product_id', 'product_category_name'],
        lower_columns=['product_category_name'],
        upper_columns=[],
    )
    df = df.withColumn("product_name_length", F.col("product_name_length").cast("int"))
    df = df.withColumn("product_description_length", F.col("product_description_length").cast("int"))
    df = df.withColumn("product_photos_qty", F.col("product_photos_qty").cast("int"))
    df = df.withColumn("product_weight_g", F.col("product_weight_g").cast("double"))
    df = df.withColumn("product_length_cm", F.col("product_length_cm").cast("double"))
    df = df.withColumn("product_height_cm", F.col("product_height_cm").cast("double"))
    df = df.withColumn("product_width_cm", F.col("product_width_cm").cast("double"))
    return df


@dp.materialized_view(
    name=SILVER_TABLE,
    comment='Cleaned product master data. Optional product description and category attributes remain nullable.',
    table_properties=SILVER_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_products():
    """Publish only records passing critical row-level rules."""
    df = _prepared_source()
    return exclude_duplicate_key_groups(df, PRIMARY_KEY_COLUMNS).drop("_raw_record_json")


@dp.temporary_view(name="q_neon_products")
def q_neon_products():
    """Expose invalid source rows to the centralized Neon quarantine dataset."""
    df = _prepared_source()
    return build_neon_quarantine(
        df,
        environment=ENVIRONMENT,
        source_table="products",
        source_id_columns=PRIMARY_KEY_COLUMNS,
        business_key_columns=BUSINESS_KEY_COLUMNS,
        hard_rules=HARD_RULES,
    )