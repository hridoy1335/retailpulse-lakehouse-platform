# Databricks notebook source
# ============================================================
# RetailPulse Gold fact dataset
# ============================================================

import sys
from pathlib import Path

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

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from retailpulse.gold.common.deterministic_key import deterministic_date_key
from retailpulse.gold.common.validation import GOLD_TABLE_PROPERTIES, retain_unique_business_key_groups

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
SILVER = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
GOLD = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
T = f"{CATALOG}.{GOLD}.fact_order_items"

HARD = {
 "order_id_required": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
 "order_item_id_required": "order_item_id IS NOT NULL AND order_item_id >= 1",
 "item_price_non_negative": "price IS NOT NULL AND price >= 0",
 "freight_non_negative": "freight_value IS NOT NULL AND freight_value >= 0",
 "item_record_key_required": "order_item_record_key IS NOT NULL",
}
WARN = {
 "product_dimension_resolved": "product_id IS NULL OR product_sk IS NOT NULL",
 "seller_dimension_resolved": "seller_id IS NULL OR seller_sk IS NOT NULL",
 "customer_dimension_resolved": "customer_id IS NULL OR customer_sk IS NOT NULL",
 "purchase_date_available": "purchase_date_key IS NOT NULL",
}

@dp.materialized_view(name=T, comment="One row per Olist order item line; item price and freight remain at line grain.", table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_order_items():
    items = retain_unique_business_key_groups(spark.read.table(f"{CATALOG}.{SILVER}.order_items"), ["order_id", "order_item_id"]).alias("i")
    orders = spark.read.table(f"{CATALOG}.{SILVER}.orders").select("order_id", "customer_id", "order_status", "order_purchase_timestamp").alias("o")
    customers = spark.read.table(f"{CATALOG}.{GOLD}.dim_customer").select("customer_id", "customer_sk", "customer_unique_id", "customer_zip_code_prefix").alias("c")
    products = spark.read.table(f"{CATALOG}.{GOLD}.dim_product").select("product_id", "product_sk", "product_category_name", "product_category_name_english").alias("p")
    sellers = spark.read.table(f"{CATALOG}.{GOLD}.dim_seller").select("seller_id", "seller_sk", "seller_zip_code_prefix").alias("s")
    geo = spark.read.table(f"{CATALOG}.{GOLD}.dim_geography").select("geography_sk", F.col("geolocation_zip_code_prefix").alias("geo_zip")).alias("g")
    joined = (items.join(orders, F.col("i.order_id") == F.col("o.order_id"), "left")
        .join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
        .join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
        .join(sellers, F.col("i.seller_id") == F.col("s.seller_id"), "left")
        .join(geo.alias("cg"), F.col("c.customer_zip_code_prefix") == F.col("cg.geo_zip"), "left")
        .join(geo.alias("sg"), F.col("s.seller_zip_code_prefix") == F.col("sg.geo_zip"), "left"))
    out = joined.select(
        F.col("i.order_id"), F.col("i.order_item_id").cast("int"),
        F.concat(F.lit("ITEM~"), F.col("i.order_id"), F.lit("~"), F.col("i.order_item_id").cast("string")).alias("order_item_record_key"),
        F.col("o.customer_id"), F.col("c.customer_unique_id"), F.col("c.customer_sk"),
        F.col("i.product_id"), F.col("p.product_sk"), F.col("p.product_category_name"), F.col("p.product_category_name_english"),
        F.col("i.seller_id"), F.col("s.seller_sk"),
        F.col("c.customer_zip_code_prefix"), F.col("cg.geography_sk").alias("customer_geography_sk"),
        F.col("s.seller_zip_code_prefix"), F.col("sg.geography_sk").alias("seller_geography_sk"),
        F.lower(F.trim(F.col("o.order_status"))).alias("order_status"),
        F.col("o.order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
        F.col("i.shipping_limit_date").cast("timestamp").alias("shipping_limit_date"),
        F.col("i.price").cast("decimal(18,2)").alias("price"),
        F.col("i.freight_value").cast("decimal(18,2)").alias("freight_value"),
        F.col("i.ingest_at").cast("timestamp").alias("source_ingest_at"),
        F.col("i.ingest_run_id").cast("string").alias("source_run_id"))
    return (out.withColumn("purchase_date_key", deterministic_date_key("order_purchase_timestamp"))
        .withColumn("item_line_count", F.lit(1).cast("int"))
        .withColumn("gross_item_value", (F.col("price") + F.col("freight_value")).cast("decimal(18,2)"))
        .withColumn("source_currency", F.lit("BRL"))
        .withColumn("source_system", F.lit("NEON_OLIST")))