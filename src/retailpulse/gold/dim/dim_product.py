# Databricks notebook source
# ============================================================
# RetailPulse Gold - Product Dimension
# Grain: one row per product_id
# SCD: Type 1 (current attributes)
# Silver inputs: products + category_translation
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
PRODUCTS_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.products"
TRANSLATION_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.category_translation"
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_product"

HARD_RULES = {
    "product_id_required": "product_id IS NOT NULL AND length(trim(product_id)) > 0",
    "product_sk_required": "product_sk IS NOT NULL AND length(trim(product_sk)) > 0",
}
WARN_RULES = {
    "translated_category_present_when_source_category_present": "product_category_name IS NULL OR product_category_name_english IS NOT NULL",
    "product_weight_non_negative": "product_weight_g IS NULL OR product_weight_g >= 0",
    "product_dimensions_non_negative": "(product_length_cm IS NULL OR product_length_cm >= 0) AND (product_height_cm IS NULL OR product_height_cm >= 0) AND (product_width_cm IS NULL OR product_width_cm >= 0)",
    "product_photos_qty_non_negative": "product_photos_qty IS NULL OR product_photos_qty >= 0",
}


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Type 1 product dimension enriched with translated category names; one row per product_id.",
    table_properties=GOLD_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def dim_product():
    products = retain_unique_business_key_groups(
        spark.read.table(PRODUCTS_TABLE), ["product_id"]
    ).alias("p")
    translations = retain_unique_business_key_groups(
        spark.read.table(TRANSLATION_TABLE), ["product_category_name"]
    ).alias("t")

    joined = products.join(
        translations,
        F.col("p.product_category_name") == F.col("t.product_category_name"),
        "left",
    )

    prepared = joined.select(
        F.lower(F.trim(F.col("p.product_id").cast("string"))).alias("product_id"),
        F.lower(F.trim(F.col("p.product_category_name").cast("string"))).alias("product_category_name"),
        F.lower(F.trim(F.col("t.product_category_name_english").cast("string"))).alias("product_category_name_english"),
        F.col("p.product_name_length").cast("int").alias("product_name_length"),
        F.col("p.product_description_length").cast("int").alias("product_description_length"),
        F.col("p.product_photos_qty").cast("int").alias("product_photos_qty"),
        F.col("p.product_weight_g").cast("double").alias("product_weight_g"),
        F.col("p.product_length_cm").cast("double").alias("product_length_cm"),
        F.col("p.product_height_cm").cast("double").alias("product_height_cm"),
        F.col("p.product_width_cm").cast("double").alias("product_width_cm"),
    )

    return prepared.withColumn(
        "product_sk",
        deterministic_entity_key("PROD", "product_id", lowercase=True),
    ).select(
        "product_sk",
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    )