# Databricks notebook source
# ============================================================
# RetailPulse - Silver Inventory Events
# Source: Confluent Kafka Bronze topic
# Target: ${catalog}.silver.inventory_events
# Type: Streaming Table
# Avro subject: SCHEMA_SUBJECT_INVENTORY
# Expected Schema ID: 100002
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
    raise ImportError(
        "Cannot locate the retailpulse package root. Set the pipeline configuration "
        "spark.retailpulse.source_root to the workspace directory that contains src/retailpulse."
    )
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))

from retailpulse.silver.common.kafka_decoder import decode_confluent_kafka_topic_stream
from retailpulse.silver.common.quality_rules import (
    SILVER_TABLE_PROPERTIES,
    build_kafka_quarantine,
)
from retailpulse.silver.common.transformations import normalize_text_columns
from retailpulse.silver.kafka.schema_registry import fetch_latest_avro_schema

ENVIRONMENT = spark.conf.get("spark.retailpulse.environment").strip().lower()
CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
BRONZE_SCHEMA = spark.conf.get("spark.retailpulse.bronze_schema", "bronze").strip().lower()
SILVER_SCHEMA = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
OPS_SCHEMA = spark.conf.get("spark.retailpulse.ops_schema", "ops").strip().lower()
SECRET_SCOPE = spark.conf.get("spark.retailpulse.secret_scope").strip()
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.kafka_events"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.inventory_events"

EXPECTED_SCHEMA_ID = 100002
TOPIC_NAME = dbutils.secrets.get(scope=SECRET_SCOPE, key="KAFKA_TOPIC_INVENTORY").strip()
SCHEMA_SUBJECT = dbutils.secrets.get(scope=SECRET_SCOPE, key="SCHEMA_SUBJECT_INVENTORY").strip()
SCHEMA_REGISTRY_URL = dbutils.secrets.get(scope=SECRET_SCOPE, key="SCHEMA_REGISTRY_URL").strip()
SCHEMA_REGISTRY_API_KEY = dbutils.secrets.get(scope=SECRET_SCOPE, key="SCHEMA_REGISTRY_API_KEY").strip()
SCHEMA_REGISTRY_API_SECRET = dbutils.secrets.get(scope=SECRET_SCOPE, key="SCHEMA_REGISTRY_API_SECRET").strip()

# Fetch the schema once when this source module is evaluated. The schema ID is
# intentionally pinned: schema evolution must be reviewed and tested explicitly.
AVRO_SCHEMA = fetch_latest_avro_schema(
    registry_url=SCHEMA_REGISTRY_URL,
    api_key=SCHEMA_REGISTRY_API_KEY,
    api_secret=SCHEMA_REGISTRY_API_SECRET,
    subject=SCHEMA_SUBJECT,
    expected_schema_id=EXPECTED_SCHEMA_ID,
)

# quantity_delta is signed: negative deltas are legitimate outbound stock
# movements and must NOT be quarantined for being negative.
HARD_RULES = {'schema_decode_succeeded': 'schema_decode_ok = true', 'event_id_required': 'event_id IS NOT NULL AND length(trim(event_id)) > 0', 'event_type_required': 'event_type IS NOT NULL AND length(trim(event_type)) > 0', 'event_time_parseable': 'event_time IS NOT NULL', 'movement_id_required': 'movement_id IS NOT NULL AND length(trim(movement_id)) > 0', 'product_id_required': 'product_id IS NOT NULL AND length(trim(product_id)) > 0', 'warehouse_id_required': 'warehouse_id IS NOT NULL AND length(trim(warehouse_id)) > 0', 'quantity_delta_required': 'quantity_delta IS NOT NULL', 'schema_version_required': 'schema_version IS NOT NULL AND schema_version >= 1', 'producer_required': 'producer IS NOT NULL AND length(trim(producer)) > 0'}
WARN_RULES = {'quantity_unit_present': 'quantity_unit IS NULL OR length(trim(quantity_unit)) > 0', 'unit_cost_non_negative_when_present': 'unit_cost_minor IS NULL OR unit_cost_minor >= 0'}


def _decoded_source():
    df = decode_confluent_kafka_topic_stream(
        spark_session=spark,
        bronze_table=BRONZE_TABLE,
        topic_name=TOPIC_NAME,
        expected_schema_id=EXPECTED_SCHEMA_ID,
        avro_schema_text=AVRO_SCHEMA,
    )
    df = normalize_text_columns(
        df,
        columns=['event_id', 'event_type', 'producer', 'quantity_unit', 'movement_reason', 'currency'],
        lower_columns=['quantity_unit', 'movement_reason'],
        upper_columns=['currency'],
    )
    df = df.withColumn("schema_version", F.col("schema_version").cast("int"))
    df = df.withColumn("quantity_delta", F.col("quantity_delta").cast("long"))
    df = df.withColumn("unit_cost_minor", F.col("unit_cost_minor").cast("long"))
    return df


@dp.table(
    name=SILVER_TABLE,
    comment='Avro-decoded inventory stock-movement events. quantity_delta is signed (negative = outbound movement); unit cost and currency remain optional.',
    table_properties=SILVER_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_inventory_events():
    """Decode, type, validate, and publish a single Kafka event topic."""
    return _decoded_source().drop("kafka_payload_base64")


@dp.temporary_view(name="q_kafka_inventory_events")
def q_kafka_inventory_events():
    """Expose invalid raw/decoded events to the centralized Kafka quarantine."""
    return build_kafka_quarantine(
        _decoded_source(),
        environment=ENVIRONMENT,
        source_table="inventory_events",
        business_key_columns=['event_id', 'movement_id', 'product_id'],
        hard_rules=HARD_RULES,
    )