# Databricks notebook source
# ============================================================
# RetailPulse Gold Ops - dataset registry and live table profile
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
from pyspark.sql.types import (StructType, StructField, StringType, ArrayType, BooleanType, LongType, TimestampType, IntegerType)
from retailpulse.gold.common.validation import GOLD_RULE_SET_VERSION

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
GOLD = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
OPS = spark.conf.get("spark.retailpulse.ops_schema", "ops").strip().lower()
TARGET = f"{CATALOG}.{OPS}.gold_dataset_registry"
REGISTRY_VERSION = "retailpulse_gold_registry_v2"

# Metadata is intentionally authored once here. Actual columns and row counts
# are read from the live Gold datasets below, so this table is self-updating.
DATASETS = [
 # dataset_name, role, type, grain, source tables, dimensions, keys, SK, FKs, SCD, fact pattern, refresh profile, business timestamp, ingest timestamp, description
 ("dim_customer","DIMENSION","MATERIALIZED_VIEW","One row per customer_id",[f"{CATALOG}.silver.customers"],[],["customer_id"],"customer_sk",[],"TYPE_1",None,"NEON_30_MIN",None,None,"Current Olist customer record; customer_unique_id is retained to identify real customers across multiple customer_id rows."),
 ("dim_product","DIMENSION","MATERIALIZED_VIEW","One row per product_id",[f"{CATALOG}.silver.products",f"{CATALOG}.silver.category_translation"],[],["product_id"],"product_sk",[],"TYPE_1",None,"NEON_30_MIN",None,None,"Product attributes enriched with translated category descriptions."),
 ("dim_seller","DIMENSION","MATERIALIZED_VIEW","One row per seller_id",[f"{CATALOG}.silver.sellers"],[],["seller_id"],"seller_sk",[],"TYPE_1",None,"NEON_30_MIN",None,None,"Current seller profile with postal and location attributes."),
 ("dim_geography","DIMENSION","MATERIALIZED_VIEW","One row per geolocation postal-code prefix",[f"{CATALOG}.silver.geolocation"],[],["geolocation_zip_code_prefix"],"geography_sk",[],"TYPE_1",None,"NEON_30_MIN",None,None,"Canonical postal-prefix geography with representative coordinates and deterministic city/state selection."),
 ("dim_date","DIMENSION","MATERIALIZED_VIEW","One row per calendar date",[],[],["full_date"],"date_key",[],"TYPE_0",None,"STATIC",None,None,"Generated calendar dimension with integer YYYYMMDD key."),
 ("fact_orders","FACT","MATERIALIZED_VIEW","One row per order_id",[f"{CATALOG}.silver.orders",f"{CATALOG}.silver.order_items",f"{CATALOG}.silver.order_payments"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_geography",f"{CATALOG}.gold.dim_date"],["order_id"],None,["customer_sk","customer_geography_sk","purchase_date_key","approved_date_key","carrier_date_key","delivered_date_key","estimated_delivery_date_key"],None,"ACCUMULATING_SNAPSHOT_STYLE","NEON_30_MIN","order_purchase_timestamp","source_ingest_at","Order header; item and payment amounts are pre-aggregated independently at order grain."),
 ("fact_order_items","FACT","MATERIALIZED_VIEW","One row per order_id + order_item_id",[f"{CATALOG}.silver.order_items",f"{CATALOG}.silver.orders"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_product",f"{CATALOG}.gold.dim_seller",f"{CATALOG}.gold.dim_geography",f"{CATALOG}.gold.dim_date"],["order_id","order_item_id"],None,["customer_sk","product_sk","seller_sk","customer_geography_sk","seller_geography_sk","purchase_date_key"],None,"TRANSACTION","NEON_30_MIN","order_purchase_timestamp","source_ingest_at","Item-line sales fact; main source for product and seller sales analytics."),
 ("fact_payments","FACT","MATERIALIZED_VIEW","One row per order_id + payment_sequential",[f"{CATALOG}.silver.order_payments",f"{CATALOG}.silver.orders"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_date"],["order_id","payment_sequential"],None,["customer_sk","order_purchase_date_key"],None,"TRANSACTION","NEON_30_MIN","order_purchase_timestamp","source_ingest_at","Payment transaction fact; date key is order purchase date because the source has no payment timestamp."),
 ("fact_reviews","FACT","MATERIALIZED_VIEW","One row per (review_id, order_id)",[f"{CATALOG}.silver.order_reviews",f"{CATALOG}.silver.orders"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_date"],["review_id","order_id"],None,["customer_sk","review_creation_date_key","review_answer_date_key"],None,"TRANSACTION","NEON_30_MIN","review_creation_date","source_ingest_at","Review fact uses composite identity because review_id alone is not unique in the profiled source."),
 ("fact_order_events","FACT","STREAMING_TABLE","One row per Kafka physical order-event record",[f"{CATALOG}.silver.order_events"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_date"],["kafka_topic","kafka_partition","kafka_offset"],None,["customer_sk","event_date_key"],None,"EVENT_TRANSACTION","KAFKA_10_MIN","event_time","ingest_at","Kafka order lifecycle message fact; Kafka amount fields are not authoritative sales revenue."),
 ("fact_inventory_events","FACT","STREAMING_TABLE","One row per Kafka physical inventory-event record",[f"{CATALOG}.silver.inventory_events"],[f"{CATALOG}.gold.dim_product",f"{CATALOG}.gold.dim_date"],["kafka_topic","kafka_partition","kafka_offset"],None,["product_sk","event_date_key"],None,"EVENT_TRANSACTION","KAFKA_10_MIN","event_time","ingest_at","Inventory movement events; signed quantity deltas are retained and simulated costs remain estimates."),
 ("fact_shipment_events","FACT","STREAMING_TABLE","One row per Kafka physical shipment-event record",[f"{CATALOG}.silver.shipment_events"],[f"{CATALOG}.gold.dim_date"],["kafka_topic","kafka_partition","kafka_offset"],None,["event_date_key","estimated_delivery_date_key","actual_delivery_date_key"],None,"EVENT_TRANSACTION","KAFKA_10_MIN","event_time","ingest_at","Shipment events with separate event, estimated-delivery and actual-delivery timestamps."),
 ("fact_customer_activity","FACT","STREAMING_TABLE","One row per Kafka physical customer-activity record",[f"{CATALOG}.silver.customer_activity_events"],[f"{CATALOG}.gold.dim_customer",f"{CATALOG}.gold.dim_product",f"{CATALOG}.gold.dim_date"],["kafka_topic","kafka_partition","kafka_offset"],None,["customer_sk","product_sk","event_date_key"],None,"EVENT_TRANSACTION","KAFKA_10_MIN","event_time","ingest_at","Customer behavior events; producer simulation records are flagged and are not real observed web activity."),
]

META_SCHEMA = StructType([
 StructField("dataset_name",StringType(),False), StructField("dataset_fqn",StringType(),False),
 StructField("dataset_role",StringType(),False), StructField("lakeflow_dataset_type",StringType(),False),
 StructField("grain_definition",StringType(),False), StructField("source_tables",ArrayType(StringType(),False),False),
 StructField("dimension_dependencies",ArrayType(StringType(),False),False), StructField("business_key_columns",ArrayType(StringType(),False),False),
 StructField("surrogate_key_column",StringType(),True), StructField("foreign_key_columns",ArrayType(StringType(),False),False),
 StructField("scd_type",StringType(),True), StructField("fact_pattern",StringType(),True),
 StructField("upstream_refresh_profile",StringType(),False), StructField("business_timestamp_column",StringType(),True),
 StructField("ingest_timestamp_column",StringType(),True), StructField("description",StringType(),False),
 StructField("registry_version",StringType(),False), StructField("dq_rule_set_version",StringType(),False),
 StructField("implementation_status",StringType(),False),
])

@dp.materialized_view(name=TARGET, comment="Automatically maintained Gold data dictionary and current table profile. One row per Gold dimension/fact; record counts and column lists are read from the actual Gold outputs.", table_properties={"retailpulse.layer":"ops_metadata","retailpulse.domain":"gold","retailpulse.registry_version":REGISTRY_VERSION,"pipelines.autoOptimize.managed":"true"})
@dp.expect_all_or_drop({"dataset_name_required":"dataset_name IS NOT NULL", "dataset_fqn_required":"dataset_fqn IS NOT NULL", "record_count_nonnegative":"record_count >= 0"})
def gold_dataset_registry():
    metadata_rows = []
    for (name, role, dtype, grain, sources, dims, bkeys, sk, fkeys, scd, pattern, refresh, ts_col, ingest_col, description) in DATASETS:
        metadata_rows.append((name, f"{CATALOG}.{GOLD}.{name}", role, dtype, grain, sources, dims, bkeys, sk, fkeys, scd, pattern, refresh, ts_col, ingest_col, description, REGISTRY_VERSION, GOLD_RULE_SET_VERSION, "IMPLEMENTED"))
    metadata = spark.createDataFrame(metadata_rows, META_SCHEMA)

    metric_frames = []
    for row in DATASETS:
        name = row[0]
        fqn = f"{CATALOG}.{GOLD}.{name}"
        ts_col = row[12]
        ingest_col = row[13]
        dataset = spark.read.table(fqn)
        latest_business = F.max(F.col(ts_col).cast("timestamp")) if ts_col and ts_col in dataset.columns else F.lit(None).cast("timestamp")
        latest_ingest = F.max(F.col(ingest_col).cast("timestamp")) if ingest_col and ingest_col in dataset.columns else F.lit(None).cast("timestamp")
        metric = dataset.agg(F.count(F.lit(1)).cast("long").alias("record_count"), latest_business.alias("latest_business_timestamp"), latest_ingest.alias("latest_source_ingest_at"))
        metric_frames.append(metric.select(F.lit(name).alias("dataset_name"), "record_count", "latest_business_timestamp", "latest_source_ingest_at", F.lit(len(dataset.columns)).cast("int").alias("column_count"), F.array(*[F.lit(c) for c in dataset.columns]).alias("column_names")))

    metrics = metric_frames[0]
    for next_metrics in metric_frames[1:]:
        metrics = metrics.unionByName(next_metrics)

    return (metadata.join(metrics, on="dataset_name", how="inner")
        .select("dataset_name", "dataset_fqn", "dataset_role", "lakeflow_dataset_type", "grain_definition",
                "source_tables", "dimension_dependencies", "business_key_columns", "surrogate_key_column",
                "foreign_key_columns", "scd_type", "fact_pattern", "upstream_refresh_profile",
                "business_timestamp_column", "ingest_timestamp_column", "description",
                "registry_version", "dq_rule_set_version", "implementation_status", "record_count",
                "column_count", "column_names", "latest_business_timestamp", "latest_source_ingest_at"))