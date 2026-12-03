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
T = f"{CATALOG}.{GOLD}.fact_reviews"
HARD = {"review_id_required": "review_id IS NOT NULL AND length(trim(review_id)) > 0", "order_id_required": "order_id IS NOT NULL AND length(trim(order_id)) > 0", "review_score_range": "review_score BETWEEN 1 AND 5", "review_creation_time_required": "review_creation_date IS NOT NULL", "review_record_key_required": "review_record_key IS NOT NULL"}
WARN = {"customer_dimension_resolved": "customer_id IS NULL OR customer_sk IS NOT NULL", "answer_after_creation": "review_answer_timestamp IS NULL OR review_answer_timestamp >= review_creation_date"}

@dp.materialized_view(name=T, comment="One row per validated (review_id, order_id) review record. Composite identity is required because review_id alone is not unique in the profiled source.", table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_reviews():
    r = retain_unique_business_key_groups(spark.read.table(f"{CATALOG}.{SILVER}.order_reviews"), ["review_id", "order_id"]).alias("r")
    o = spark.read.table(f"{CATALOG}.{SILVER}.orders").select("order_id", "customer_id").alias("o")
    c = spark.read.table(f"{CATALOG}.{GOLD}.dim_customer").select("customer_id", "customer_sk", "customer_unique_id").alias("c")
    j = r.join(o, F.col("r.order_id") == F.col("o.order_id"), "left").join(c, F.col("o.customer_id") == F.col("c.customer_id"), "left")
    out = j.select(
      F.col("r.review_id"), F.col("r.order_id"),
      F.concat(F.lit("REV~"), F.col("r.review_id"), F.lit("~"), F.col("r.order_id")).alias("review_record_key"),
      F.col("o.customer_id"), F.col("c.customer_sk"), F.col("c.customer_unique_id"),
      F.col("r.review_score").cast("int"), F.col("r.review_comment_title"), F.col("r.review_comment_message"),
      F.col("r.review_creation_date").cast("timestamp").alias("review_creation_date"),
      F.col("r.review_answer_timestamp").cast("timestamp").alias("review_answer_timestamp"),
      F.col("r.ingest_at").cast("timestamp").alias("source_ingest_at"), F.col("r.ingest_run_id").cast("string").alias("source_run_id"))
    return (out.withColumn("review_creation_date_key", deterministic_date_key("review_creation_date"))
      .withColumn("review_answer_date_key", deterministic_date_key("review_answer_timestamp"))
      .withColumn("review_count", F.lit(1).cast("int"))
      .withColumn("response_duration_hours", F.when(F.col("review_answer_timestamp") >= F.col("review_creation_date"), ((F.col("review_answer_timestamp").cast("long") - F.col("review_creation_date").cast("long")) / 3600.0)).otherwise(None).cast("decimal(18,2)"))
      .withColumn("source_system", F.lit("NEON_OLIST")))