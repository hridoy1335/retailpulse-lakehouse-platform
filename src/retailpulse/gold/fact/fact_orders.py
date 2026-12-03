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
T = f"{CATALOG}.{GOLD}.fact_orders"
ORDERS = f"{CATALOG}.{SILVER}.orders"
ITEMS = f"{CATALOG}.{SILVER}.order_items"
PAYMENTS = f"{CATALOG}.{SILVER}.order_payments"
CUSTOMERS = f"{CATALOG}.{GOLD}.dim_customer"
GEOGRAPHY = f"{CATALOG}.{GOLD}.dim_geography"

HARD = {
    "order_id_required": "order_id IS NOT NULL AND length(trim(order_id)) > 0",
    "purchase_timestamp_required": "order_purchase_timestamp IS NOT NULL",
    "order_count_is_one": "order_count = 1",
}
WARN = {
    "customer_dimension_resolved": "customer_sk IS NOT NULL",
    "customer_geography_resolved_when_prefix_present": "customer_zip_code_prefix IS NULL OR customer_geography_sk IS NOT NULL",
    "approval_not_before_purchase": "order_approved_at IS NULL OR order_approved_at >= order_purchase_timestamp",
    "carrier_not_before_purchase": "order_delivered_carrier_date IS NULL OR order_delivered_carrier_date >= order_purchase_timestamp",
    "delivery_not_before_purchase": "order_delivered_customer_date IS NULL OR order_delivered_customer_date >= order_purchase_timestamp",
    "delivered_status_has_delivery_timestamp": "order_status <> 'delivered' OR order_delivered_customer_date IS NOT NULL",
}

def _item_agg():
    d = spark.read.table(ITEMS)
    return d.groupBy("order_id").agg(
        F.count(F.lit(1)).cast("long").alias("item_line_count"),
        F.sum(F.col("price").cast("decimal(18,2)")).cast("decimal(18,2)").alias("item_price_total"),
        F.sum(F.col("freight_value").cast("decimal(18,2)")).cast("decimal(18,2)").alias("freight_total"),
        F.sum((F.col("price").cast("decimal(18,2)") + F.col("freight_value").cast("decimal(18,2)"))).cast("decimal(18,2)").alias("gross_item_value"))

def _payment_agg():
    d = spark.read.table(PAYMENTS)
    return d.groupBy("order_id").agg(
        F.count(F.lit(1)).cast("long").alias("payment_record_count"),
        F.sum(F.col("payment_value").cast("decimal(18,2)")).cast("decimal(18,2)").alias("payment_total"))

@dp.materialized_view(name=T, comment="One row per Olist order; item and payment amounts are independently aggregated before joining to prevent fanout.", table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_orders():
    o = retain_unique_business_key_groups(spark.read.table(ORDERS), ["order_id"]).alias("o")
    c = spark.read.table(CUSTOMERS).select("customer_sk", "customer_id", "customer_zip_code_prefix").alias("c")
    g = spark.read.table(GEOGRAPHY).select("geography_sk", F.col("geolocation_zip_code_prefix").alias("geo_zip")).alias("g")
    i = _item_agg().alias("i")
    p = _payment_agg().alias("p")
    j = (o.join(c, F.col("o.customer_id") == F.col("c.customer_id"), "left")
           .join(g, F.col("c.customer_zip_code_prefix") == F.col("g.geo_zip"), "left")
           .join(i, F.col("o.order_id") == F.col("i.order_id"), "left")
           .join(p, F.col("o.order_id") == F.col("p.order_id"), "left"))
    x = j.select(
        F.col("o.order_id").alias("order_id"), F.col("o.customer_id").alias("customer_id"),
        F.col("c.customer_sk").alias("customer_sk"),
        F.col("c.customer_zip_code_prefix").alias("customer_zip_code_prefix"),
        F.col("g.geography_sk").alias("customer_geography_sk"),
        F.lower(F.trim(F.col("o.order_status"))).alias("order_status"),
        F.col("o.order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
        F.col("o.order_approved_at").cast("timestamp").alias("order_approved_at"),
        F.col("o.order_delivered_carrier_date").cast("timestamp").alias("order_delivered_carrier_date"),
        F.col("o.order_delivered_customer_date").cast("timestamp").alias("order_delivered_customer_date"),
        F.col("o.order_estimated_delivery_date").cast("timestamp").alias("order_estimated_delivery_date"),
        F.col("o.ingest_at").cast("timestamp").alias("source_ingest_at"),
        F.col("o.ingest_run_id").cast("string").alias("source_run_id"),
        F.col("i.item_line_count"), F.col("i.item_price_total"), F.col("i.freight_total"), F.col("i.gross_item_value"),
        F.col("p.payment_record_count"), F.col("p.payment_total"))
    return (x
        .withColumn("purchase_date_key", deterministic_date_key("order_purchase_timestamp"))
        .withColumn("approved_date_key", deterministic_date_key("order_approved_at"))
        .withColumn("carrier_date_key", deterministic_date_key("order_delivered_carrier_date"))
        .withColumn("delivered_date_key", deterministic_date_key("order_delivered_customer_date"))
        .withColumn("estimated_delivery_date_key", deterministic_date_key("order_estimated_delivery_date"))
        .withColumn("order_count", F.lit(1).cast("int"))
        .withColumn("item_line_count", F.coalesce(F.col("item_line_count"), F.lit(0).cast("long")))
        .withColumn("payment_record_count", F.coalesce(F.col("payment_record_count"), F.lit(0).cast("long")))
        .withColumn("approval_duration_minutes", F.when(F.col("order_approved_at") >= F.col("order_purchase_timestamp"), ((F.col("order_approved_at").cast("long") - F.col("order_purchase_timestamp").cast("long")) / 60.0)).otherwise(None).cast("decimal(18,2)"))
        .withColumn("delivery_duration_hours", F.when(F.col("order_delivered_customer_date") >= F.col("order_purchase_timestamp"), ((F.col("order_delivered_customer_date").cast("long") - F.col("order_purchase_timestamp").cast("long")) / 3600.0)).otherwise(None).cast("decimal(18,2)"))
        .withColumn("delivery_delay_days", F.when(F.col("order_delivered_customer_date").isNotNull() & F.col("order_estimated_delivery_date").isNotNull(), F.datediff(F.to_date("order_delivered_customer_date"), F.to_date("order_estimated_delivery_date"))).otherwise(None).cast("int"))
        .withColumn("is_delivered_late", F.when(F.col("order_delivered_customer_date").isNotNull() & F.col("order_estimated_delivery_date").isNotNull(), F.to_date("order_delivered_customer_date") > F.to_date("order_estimated_delivery_date")).otherwise(None).cast("boolean"))
        .withColumn("is_delivered", F.col("order_status") == "delivered")
        .withColumn("is_cancelled", F.col("order_status").isin("canceled", "cancelled", "unavailable"))
        .withColumn("source_currency", F.lit("BRL"))
        .withColumn("source_system", F.lit("NEON_OLIST"))
        .withColumn("data_origin", F.lit("OLIST_HISTORICAL_DATASET")))