# Databricks notebook source
# ============================================================
# RetailPulse - Silver Order Reviews
# Source: ${catalog}.bronze.order_reviews
# Target: ${catalog}.silver.order_reviews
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
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.order_reviews"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.order_reviews"

PRIMARY_KEY_COLUMNS = ['review_id', 'order_id']
BUSINESS_KEY_COLUMNS = ['review_id', 'order_id']

HARD_RULES = {'review_id_required': 'review_id IS NOT NULL AND length(trim(review_id)) > 0', 'order_id_required': 'order_id IS NOT NULL AND length(trim(order_id)) > 0', 'review_score_range': 'review_score IS NOT NULL AND review_score BETWEEN 1 AND 5', 'review_creation_date_required': 'review_creation_date IS NOT NULL'}
WARN_RULES = {'answer_after_creation': 'review_answer_timestamp IS NULL OR review_answer_timestamp >= review_creation_date'}


def _prepared_source():
    df = with_raw_record_json(spark.read.table(BRONZE_TABLE))
    df = normalize_text_columns(
        df,
        columns=['review_id', 'order_id', 'review_comment_title', 'review_comment_message'],
        lower_columns=[],
        upper_columns=[],
    )
    df = df.withColumn("review_score", F.col("review_score").cast("int"))
    df = df.withColumn("review_creation_date", F.col("review_creation_date").cast("timestamp"))
    df = df.withColumn("review_answer_timestamp", F.col("review_answer_timestamp").cast("timestamp"))
    return df


@dp.materialized_view(
    name=SILVER_TABLE,
    comment='Cleaned order review data. Review titles and messages are optional and remain nullable.',
    table_properties=SILVER_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_order_reviews():
    """Publish only records passing critical row-level rules."""
    df = _prepared_source()
    return exclude_duplicate_key_groups(df, PRIMARY_KEY_COLUMNS).drop("_raw_record_json")


@dp.temporary_view(name="q_neon_order_reviews")
def q_neon_order_reviews():
    """Expose invalid source rows to the centralized Neon quarantine dataset."""
    df = _prepared_source()
    return build_neon_quarantine(
        df,
        environment=ENVIRONMENT,
        source_table="order_reviews",
        source_id_columns=PRIMARY_KEY_COLUMNS,
        business_key_columns=BUSINESS_KEY_COLUMNS,
        hard_rules=HARD_RULES,
    )