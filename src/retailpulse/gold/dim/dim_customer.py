# Databricks notebook source
# ============================================================
# RetailPulse Gold - Customer Dimension
# Grain: one row per Olist customer_id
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
SOURCE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.customers"
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_customer"

HARD_RULES = {
    "customer_id_required": "customer_id IS NOT NULL AND length(trim(customer_id)) > 0",
    "customer_sk_required": "customer_sk IS NOT NULL AND length(trim(customer_sk)) > 0",
}
WARN_RULES = {
    "customer_unique_id_present": "customer_unique_id IS NOT NULL AND length(trim(customer_unique_id)) > 0",
    "customer_zip_prefix_format": "customer_zip_code_prefix IS NULL OR CAST(customer_zip_code_prefix AS STRING) RLIKE '^[0-9]{5}$'",
    "customer_state_format": "customer_state IS NULL OR length(trim(customer_state)) = 2",
}


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Type 1 customer dimension; one row per Olist customer_id. customer_unique_id identifies real customers across multiple Olist customer records.",
    table_properties=GOLD_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def dim_customer():
    source = spark.read.table(SOURCE_TABLE)
    source = retain_unique_business_key_groups(source, ["customer_id"])

    prepared = (
        source
        .withColumn("customer_id", F.lower(F.trim(F.col("customer_id").cast("string"))))
        .withColumn("customer_unique_id", F.lower(F.trim(F.col("customer_unique_id").cast("string"))))
        .withColumn("customer_zip_code_prefix", F.trim(F.col("customer_zip_code_prefix").cast("string")))
        .withColumn("customer_city", F.lower(F.trim(F.col("customer_city").cast("string"))))
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state").cast("string"))))
        .withColumn("customer_sk", deterministic_entity_key("CUST", "customer_id", lowercase=True))
    )

    return prepared.select(
        "customer_sk",
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    )