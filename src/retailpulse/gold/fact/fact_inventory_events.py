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
SOURCE = f"{CATALOG}.{SILVER}.inventory_events"
TARGET = f"{CATALOG}.{GOLD}.fact_inventory_events"
HARD = {'kafka_topic_required': 'kafka_topic IS NOT NULL', 'kafka_partition_required': 'kafka_partition IS NOT NULL', 'kafka_offset_required': 'kafka_offset IS NOT NULL', 'kafka_record_key_required': 'kafka_record_key IS NOT NULL', 'event_id_required': 'event_id IS NOT NULL AND length(trim(event_id)) > 0', 'movement_id_required': 'movement_id IS NOT NULL AND length(trim(movement_id)) > 0', 'product_id_required': 'product_id IS NOT NULL AND length(trim(product_id)) > 0', 'event_time_required': 'event_time IS NOT NULL', 'quantity_delta_required': 'quantity_delta IS NOT NULL'}
WARN = {'product_dimension_resolved': 'product_id IS NULL OR product_sk IS NOT NULL', 'estimated_cost_nonnegative': 'estimated_unit_cost_minor IS NULL OR estimated_unit_cost_minor >= 0'}

@dp.table(name=TARGET, comment='One row per physical Kafka inventory-movement record. Quantity delta is signed; estimated costs from simulation are not actual procurement costs.', table_properties=GOLD_TABLE_PROPERTIES)
@dp.expect_all_or_drop(HARD)
@dp.expect_all(WARN)
def fact_inventory_events():
    source = kafka_lineage(spark.readStream.table(SOURCE))
    products = spark.read.table(f"{CATALOG}.{GOLD}.dim_product").select("product_id", "product_sk", "product_category_name_english").alias("p")
    joined = source.alias("e").join(products, F.col("e.product_id") == F.col("p.product_id"), "left")
    out = joined.select(
        F.col("e.kafka_record_key"), F.col("e.kafka_record_id"), F.col("e.kafka_topic"), F.col("e.kafka_partition"), F.col("e.kafka_offset"), F.col("e.kafka_timestamp"),
        F.col("e.event_id"), F.col("e.event_type"), F.col("e.event_time"), F.col("e.movement_id"), F.col("e.product_id"), F.col("p.product_sk"), F.col("p.product_category_name_english"),
        F.col("e.warehouse_id"), F.col("e.quantity_delta").cast("long"), F.col("e.quantity_unit"), F.col("e.movement_reason"),
        F.col("e.unit_cost_minor").cast("long").alias("estimated_unit_cost_minor"), F.col("e.currency"), F.col("e.reference_id"), F.col("e.reference_type"),
        F.col("e.correlation_id"), F.col("e.simulation_run_id"), F.col("e.producer"), F.col("e.schema_version"), F.col("e.observed_schema_id"),
        F.col("e.sample_percentage"), F.col("e.sample_bucket"), F.col("e.environment"), F.col("e.ingest_at"), F.col("e.is_simulated"))
    return (out.withColumn("event_date_key", deterministic_date_key("event_time"))
        .withColumn("estimated_extended_cost_minor", (F.abs(F.col("quantity_delta")) * F.col("estimated_unit_cost_minor")).cast("long"))
        .withColumn("movement_count", F.lit(1).cast("int")))