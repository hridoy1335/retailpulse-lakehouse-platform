# Databricks notebook source
# ============================================================
# RetailPulse Gold - Geography Dimension
# Grain: one row per geolocation_zip_code_prefix
# SCD: Type 1 (current canonical postal-code mapping)
# ============================================================

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

from retailpulse.gold.common.deterministic_keys import deterministic_entity_key
from retailpulse.gold.common.validation import GOLD_TABLE_PROPERTIES

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
SILVER_SCHEMA = spark.conf.get("spark.retailpulse.silver_schema", "silver").strip().lower()
GOLD_SCHEMA = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
SOURCE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.geolocation"
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_geography"

HARD_RULES = {
    "geography_sk_required": "geography_sk IS NOT NULL AND length(trim(geography_sk)) > 0",
    "postal_prefix_required": "geolocation_zip_code_prefix IS NOT NULL AND length(trim(geolocation_zip_code_prefix)) > 0",
    "latitude_in_global_range": "center_latitude IS NULL OR center_latitude BETWEEN -90 AND 90",
    "longitude_in_global_range": "center_longitude IS NULL OR center_longitude BETWEEN -180 AND 180",
}
WARN_RULES = {
    "postal_prefix_five_digits": "geolocation_zip_code_prefix RLIKE '^[0-9]{5}$'",
    "brazil_latitude_plausibility": "center_latitude IS NULL OR center_latitude BETWEEN -35 AND 6",
    "brazil_longitude_plausibility": "center_longitude IS NULL OR center_longitude BETWEEN -75 AND -30",
    "city_present": "geolocation_city IS NOT NULL AND length(trim(geolocation_city)) > 0",
    "state_present": "geolocation_state IS NOT NULL AND length(trim(geolocation_state)) = 2",
}


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Type 1 geography dimension; one deterministic representative location per postal-code prefix. Coordinates are averaged and city/state use the most frequent pair with deterministic tie-breaking.",
    table_properties=GOLD_TABLE_PROPERTIES,
    cluster_by=["geolocation_zip_code_prefix"],
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def dim_geography():
    source = (
        spark.read.table(SOURCE_TABLE)
        .select(
            F.trim(F.col("geolocation_zip_code_prefix").cast("string")).alias("geolocation_zip_code_prefix"),
            F.lower(F.trim(F.col("geolocation_city").cast("string"))).alias("geolocation_city"),
            F.upper(F.trim(F.col("geolocation_state").cast("string"))).alias("geolocation_state"),
            F.col("geolocation_lat").cast("double").alias("geolocation_lat"),
            F.col("geolocation_lng").cast("double").alias("geolocation_lng"),
        )
        .filter(
            F.col("geolocation_zip_code_prefix").isNotNull()
            & (F.length(F.col("geolocation_zip_code_prefix")) > 0)
        )
    )

    coordinate_stats = source.groupBy("geolocation_zip_code_prefix").agg(
        F.avg("geolocation_lat").alias("center_latitude"),
        F.avg("geolocation_lng").alias("center_longitude"),
        F.count(F.lit(1)).cast("long").alias("geolocation_record_count"),
        F.countDistinct("geolocation_city", "geolocation_state").cast("long").alias("location_variant_count"),
    )

    place_counts = (
        source.groupBy(
            "geolocation_zip_code_prefix",
            "geolocation_city",
            "geolocation_state",
        )
        .agg(F.count(F.lit(1)).alias("_place_count"))
    )
    place_window = Window.partitionBy("geolocation_zip_code_prefix").orderBy(
        F.col("_place_count").desc(),
        F.coalesce(F.col("geolocation_city"), F.lit("~")).asc(),
        F.coalesce(F.col("geolocation_state"), F.lit("~")).asc(),
    )
    canonical_place = (
        place_counts
        .withColumn("_place_rank", F.row_number().over(place_window))
        .filter(F.col("_place_rank") == 1)
        .select(
            "geolocation_zip_code_prefix",
            "geolocation_city",
            "geolocation_state",
        )
    )

    prepared = coordinate_stats.join(
        canonical_place,
        on="geolocation_zip_code_prefix",
        how="inner",
    ).withColumn(
        "geography_sk",
        deterministic_entity_key("GEO", "geolocation_zip_code_prefix"),
    )

    return prepared.select(
        "geography_sk",
        "geolocation_zip_code_prefix",
        "geolocation_city",
        "geolocation_state",
        "center_latitude",
        "center_longitude",
        "geolocation_record_count",
        "location_variant_count",
    )