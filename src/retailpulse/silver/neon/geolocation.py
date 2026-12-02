# Databricks notebook source
# ============================================================
# RetailPulse - Silver Geolocation
# Source: ${catalog}.bronze.geolocation
# Target: ${catalog}.silver.geolocation
# Type: Materialized View (batch-derived)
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

from retailpulse.silver.common.quality_rules import (
    SILVER_TABLE_PROPERTIES,
    build_neon_quarantine,
)
from retailpulse.silver.common.transformations import (
    exclude_duplicate_key_groups,
    normalize_text_columns,
    with_raw_record_json,
)

ENVIRONMENT = spark.conf.get("spark.retailpulse.environment").strip().lower()
CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
BRONZE_SCHEMA = spark.conf.get("spark.retailpulse.bronze_schema", "bronze").strip().lower()
SILVER_SCHEMA = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
OPS_SCHEMA = spark.conf.get("spark.retailpulse.ops_schema", "ops").strip().lower()
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.geolocation"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.geolocation"

PRIMARY_KEY_COLUMNS = ['geolocation_id']
BUSINESS_KEY_COLUMNS = ['geolocation_id', 'geolocation_zip_code_prefix']

HARD_RULES = {'geolocation_id_required': 'geolocation_id IS NOT NULL', 'latitude_global_bounds': 'geolocation_lat IS NOT NULL AND geolocation_lat BETWEEN -90 AND 90', 'longitude_global_bounds': 'geolocation_lng IS NOT NULL AND geolocation_lng BETWEEN -180 AND 180'}
WARN_RULES = {'brazil_latitude_plausibility': 'geolocation_lat IS NULL OR geolocation_lat BETWEEN -35 AND 6', 'brazil_longitude_plausibility': 'geolocation_lng IS NULL OR geolocation_lng BETWEEN -75 AND -30', 'zip_prefix_format': "geolocation_zip_code_prefix IS NULL OR geolocation_zip_code_prefix RLIKE '^[0-9]{5}$'"}


def _prepared_source():
    # Bronze ingests the source (Postgres olist_geolocation) column names
    # (zip_code_prefix, latitude, longitude, city, state). Silver
    # republishes them under the geolocation_* naming used downstream.
    df = (
        with_raw_record_json(spark.read.table(BRONZE_TABLE))
        .withColumnRenamed("zip_code_prefix", "geolocation_zip_code_prefix")
        .withColumnRenamed("latitude", "geolocation_lat")
        .withColumnRenamed("longitude", "geolocation_lng")
        .withColumnRenamed("city", "geolocation_city")
        .withColumnRenamed("state", "geolocation_state")
    )
    df = normalize_text_columns(
        df,
        columns=['geolocation_zip_code_prefix', 'geolocation_city', 'geolocation_state'],
        lower_columns=['geolocation_city'],
        upper_columns=['geolocation_state'],
    )
    df = df.withColumn("geolocation_id", F.col("geolocation_id").cast("long"))
    df = df.withColumn("geolocation_lat", F.col("geolocation_lat").cast("double"))
    df = df.withColumn("geolocation_lng", F.col("geolocation_lng").cast("double"))
    df = df.withColumn("geolocation_zip_code_prefix", F.col("geolocation_zip_code_prefix").cast("string"))
    return df


@dp.materialized_view(
    name=SILVER_TABLE,
    comment='Cleaned geolocation reference data. Global coordinate bounds quarantine impossible coordinates; Brazil-specific range checks warn only.',
    table_properties=SILVER_TABLE_PROPERTIES,
    cluster_by=['geolocation_zip_code_prefix'],
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def silver_geolocation():
    """Publish only records passing critical row-level rules."""
    df = _prepared_source()
    return exclude_duplicate_key_groups(df, PRIMARY_KEY_COLUMNS).drop("_raw_record_json")


@dp.temporary_view(name="q_neon_geolocation")
def q_neon_geolocation():
    """Expose invalid source rows to the centralized Neon quarantine dataset."""
    df = _prepared_source()
    return build_neon_quarantine(
        df,
        environment=ENVIRONMENT,
        source_table="geolocation",
        source_id_columns=PRIMARY_KEY_COLUMNS,
        business_key_columns=BUSINESS_KEY_COLUMNS,
        hard_rules=HARD_RULES,
    )