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
from retailpulse.gold.common.validation import GOLD_TABLE_PROPERTIES, kafka_lineage

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
SILVER = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
GOLD = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
SOURCE = f"{CATALOG}.{SILVER}.order_events"
TARGET = f"{CATALOG}.{GOLD}.fact_order_events"
HARD = {'kafka_topic_required': 'kafka_topic IS NOT NULL', 'kafka_partition_required': 'kafka_partition IS NOT NULL', 'kafka_offset_required': 'kafka_offset IS NOT NULL', 'kafka_record_key_required': 'kafka_record_key IS NOT NULL', 'event_id_required': 'event_id IS NOT NULL AND length(trim(event_id)) > 0', 'order_id_required': 'order_id IS NOT NULL AND length(trim(order_id)) > 0', 'event_time_required': 'event_time IS NOT NULL'}
WARN = {'customer_dimension_resolved': 'customer_id IS NULL OR customer_sk IS NOT NULL', 'reported_amount_nonnegative': 'reported_total_amount_minor IS NULL OR reported_total_amount_minor >= 0'}

@dp.table(name=TARGET, comment='One row per physical Kafka order-event record. Kafka-reported amounts are operational payload values, not authoritative sales revenue.', table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_order_events():
    source = kafka_lineage(spark.readStream.table(SOURCE))
    customers = spark.read.table(f"{CATALOG}.{GOLD}.dim_customer").select("customer_id", "customer_sk").alias("c")
    joined = source.alias("e").join(customers, F.col("e.customer_id") == F.col("c.customer_id"), "left")
    return (joined.select(
        F.col("e.kafka_record_key"), F.col("e.kafka_record_id"), F.col("e.kafka_topic"), F.col("e.kafka_partition"), F.col("e.kafka_offset"), F.col("e.kafka_timestamp"),
        F.col("e.event_id"), F.col("e.event_type"), F.col("e.event_time"), F.col("e.order_id"), F.col("e.customer_id"), F.col("c.customer_sk"),
        F.col("e.order_status"), F.col("e.total_amount_minor").cast("long").alias("reported_total_amount_minor"), F.col("e.currency"), F.col("e.item_count").cast("int").alias("reported_item_count"),
        F.col("e.payment_method"), F.col("e.cancellation_reason"), F.col("e.correlation_id"), F.col("e.simulation_run_id"), F.col("e.producer"),
        F.col("e.schema_version"), F.col("e.observed_schema_id"), F.col("e.sample_percentage"), F.col("e.sample_bucket"), F.col("e.environment"), F.col("e.ingest_at"),
        F.col("e.is_simulated"))
      .withColumn("event_date_key", deterministic_date_key("event_time"))
      .withColumn("event_count", F.lit(1).cast("int")))