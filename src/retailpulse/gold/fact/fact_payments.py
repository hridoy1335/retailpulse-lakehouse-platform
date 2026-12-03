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
T = f"{CATALOG}.{GOLD}.fact_payments"
HARD = {"order_id_required": "order_id IS NOT NULL", "payment_sequence_required": "payment_sequential IS NOT NULL AND payment_sequential >= 1", "payment_value_non_negative": "payment_value IS NOT NULL AND payment_value >= 0", "payment_record_key_required": "payment_record_key IS NOT NULL"}
WARN = {"customer_dimension_resolved": "customer_id IS NULL OR customer_sk IS NOT NULL", "purchase_date_available": "order_purchase_date_key IS NOT NULL", "payment_type_present": "payment_type IS NOT NULL AND length(trim(payment_type)) > 0"}

@dp.materialized_view(name=T, comment="One row per order_id and payment_sequential. The date key is explicitly the order purchase date because the source has no payment timestamp.", table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_payments():
    p = retain_unique_business_key_groups(spark.read.table(f"{CATALOG}.{SILVER}.order_payments"), ["order_id", "payment_sequential"]).alias("p")
    o = spark.read.table(f"{CATALOG}.{SILVER}.orders").select("order_id", "customer_id", "order_purchase_timestamp").alias("o")
    c = spark.read.table(f"{CATALOG}.{GOLD}.dim_customer").select("customer_id", "customer_sk").alias("c")
    j = p.join(o, F.col("p.order_id") == F.col("o.order_id"), "left").join(c, F.col("o.customer_id") == F.col("c.customer_id"), "left")
    out = j.select(
      F.col("p.order_id"), F.col("p.payment_sequential").cast("int"),
      F.concat(F.lit("PAY~"), F.col("p.order_id"), F.lit("~"), F.col("p.payment_sequential").cast("string")).alias("payment_record_key"),
      F.col("o.customer_id"), F.col("c.customer_sk"),
      F.lower(F.trim(F.col("p.payment_type"))).alias("payment_type"),
      F.col("p.payment_installments").cast("int"), F.col("p.payment_value").cast("decimal(18,2)"),
      F.col("o.order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
      F.col("p.ingest_at").cast("timestamp").alias("source_ingest_at"),
      F.col("p.ingest_run_id").cast("string").alias("source_run_id"))
    return (out.withColumn("order_purchase_date_key", deterministic_date_key("order_purchase_timestamp"))
      .withColumn("payment_record_count", F.lit(1).cast("int"))
      .withColumn("source_currency", F.lit("BRL"))
      .withColumn("source_system", F.lit("NEON_OLIST")))