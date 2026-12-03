# Databricks notebook source
# ============================================================
# RetailPulse Gold - Seller Dimension
# Grain: one row per seller_id
# SCD: Type 1 (current attributes)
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
    raise ImportError("Cannot locate the retailpulse package root; check spark.retailpulse.source_root.")
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))

from retailpulse.gold.common.deterministic_keys import deterministic_entity_key
from retailpulse.gold.common.validation import GOLD_TABLE_PROPERTIES, retain_unique_business_key_groups

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
SILVER_SCHEMA = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
GOLD_SCHEMA = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
SOURCE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.sellers"
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_seller"

HARD_RULES = {
    "seller_id_required": "seller_id IS NOT NULL AND length(trim(seller_id)) > 0",
    "seller_sk_required": "seller_sk IS NOT NULL AND length(trim(seller_sk)) > 0",
}
WARN_RULES = {
    "seller_zip_prefix_format": "seller_zip_code_prefix IS NULL OR CAST(seller_zip_code_prefix AS STRING) RLIKE '^[0-9]{5}$'",
    "seller_state_format": "seller_state IS NULL OR length(trim(seller_state)) = 2",
}


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Type 1 seller dimension; one row per seller_id with normalized seller location attributes.",
    table_properties=GOLD_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def dim_seller():
    source = retain_unique_business_key_groups(
        spark.read.table(SOURCE_TABLE), ["seller_id"]
    )
    prepared = (
        source
        .withColumn("seller_id", F.lower(F.trim(F.col("seller_id").cast("string"))))
        .withColumn("seller_zip_code_prefix", F.trim(F.col("seller_zip_code_prefix").cast("string")))
        .withColumn("seller_city", F.lower(F.trim(F.col("seller_city").cast("string"))))
        .withColumn("seller_state", F.upper(F.trim(F.col("seller_state").cast("string"))))
        .withColumn("seller_sk", deterministic_entity_key("SELL", "seller_id", lowercase=True))
    )

    return prepared.select(
        "seller_sk",
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    )