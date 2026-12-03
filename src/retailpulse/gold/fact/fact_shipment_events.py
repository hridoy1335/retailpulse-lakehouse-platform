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
SOURCE = f"{CATALOG}.{SILVER}.shipment_events"
TARGET = f"{CATALOG}.{GOLD}.fact_shipment_events"
HARD = {'kafka_topic_required': 'kafka_topic IS NOT NULL', 'kafka_partition_required': 'kafka_partition IS NOT NULL', 'kafka_offset_required': 'kafka_offset IS NOT NULL', 'kafka_record_key_required': 'kafka_record_key IS NOT NULL', 'event_id_required': 'event_id IS NOT NULL AND length(trim(event_id)) > 0', 'shipment_id_required': 'shipment_id IS NOT NULL AND length(trim(shipment_id)) > 0', 'order_id_required': 'order_id IS NOT NULL AND length(trim(order_id)) > 0', 'event_time_required': 'event_time IS NOT NULL', 'shipment_status_required': 'shipment_status IS NOT NULL'}
WARN = {'actual_delivery_not_before_event': 'actual_delivery_time IS NULL OR actual_delivery_time >= event_time', 'estimated_delivery_present_when_expected': 'estimated_delivery_time_raw IS NULL OR estimated_delivery_time IS NOT NULL'}

@dp.table(name=TARGET, comment='One row per physical Kafka shipment-event record. Estimated/actual delivery timestamps are preserved separately; simulated records remain flagged.', table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_shipment_events():
    source = kafka_lineage(spark.readStream.table(SOURCE))
    out = source.select(
        "kafka_record_key", "kafka_record_id", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
        "event_id", "event_type", "event_time", "shipment_id", "order_id", "shipment_status", "carrier_id",
        "estimated_delivery_time", "estimated_delivery_time_raw", "actual_delivery_time", "actual_delivery_time_raw",
        "location_code", "failure_reason", "correlation_id", "simulation_run_id", "producer", "schema_version", "observed_schema_id",
        "sample_percentage", "sample_bucket", "environment", "ingest_at", "is_simulated")
    return (out.withColumn("event_date_key", deterministic_date_key("event_time"))
        .withColumn("estimated_delivery_date_key", deterministic_date_key("estimated_delivery_time"))
        .withColumn("actual_delivery_date_key", deterministic_date_key("actual_delivery_time"))
        .withColumn("delivery_delay_days", F.when(F.col("actual_delivery_time").isNotNull() & F.col("estimated_delivery_time").isNotNull(), F.datediff(F.to_date("actual_delivery_time"), F.to_date("estimated_delivery_time"))).otherwise(None).cast("int"))
        .withColumn("shipment_event_count", F.lit(1).cast("int")))