# Databricks notebook source
# ============================================================
# RetailPulse Gold - Date Dimension
# Grain: one row per calendar date
# SCD: Type 0 (static calendar attributes)
# Date key: integer YYYYMMDD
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
    raise ImportError("Cannot locate the retailpulse package root; check spark.retailpulse.source_root.")
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))

from retailpulse.gold.common.deterministic_keys import deterministic_date_key
from retailpulse.gold.common.validation import GOLD_TABLE_PROPERTIES

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
GOLD_SCHEMA = spark.conf.get("spark.retailpulse.gold_schema", "gold").strip().lower()
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_date"

# Olist history starts in 2016; the upper bound covers current simulated events
# and a reasonable future planning horizon. Extend both constants if required.
DATE_START = "2016-01-01"
DATE_END = "2035-12-31"

HARD_RULES = {
    "date_key_required": "date_key IS NOT NULL",
    "full_date_required": "full_date IS NOT NULL",
}
WARN_RULES = {
    "date_key_matches_full_date": "date_key = CAST(date_format(full_date, 'yyyyMMdd') AS INT)",
    "month_number_valid": "month_number BETWEEN 1 AND 12",
    "quarter_valid": "quarter_number BETWEEN 1 AND 4",
}


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Static Type 0 calendar dimension from 2016-01-01 through 2035-12-31, with deterministic integer YYYYMMDD keys.",
    table_properties=GOLD_TABLE_PROPERTIES,
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect_all(WARN_RULES)
def dim_date():
    dates = spark.range(1).select(
        F.explode(
            F.sequence(
                F.to_date(F.lit(DATE_START)),
                F.to_date(F.lit(DATE_END)),
                F.expr("INTERVAL 1 DAY"),
            )
        ).alias("full_date")
    )

    prepared = (
        dates
        .withColumn("date_key", deterministic_date_key("full_date"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week_number", F.dayofweek("full_date"))
        .withColumn("day_name", F.date_format("full_date", "EEEE"))
        .withColumn("day_short_name", F.date_format("full_date", "EEE"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("month_number", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("month_short_name", F.date_format("full_date", "MMM"))
        .withColumn("quarter_number", F.quarter("full_date"))
        .withColumn("quarter_name", F.concat(F.lit("Q"), F.quarter("full_date").cast("string")))
        .withColumn("year_number", F.year("full_date"))
        .withColumn("year_month", F.date_format("full_date", "yyyy-MM"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
        .withColumn("is_month_start", F.dayofmonth("full_date") == 1)
        .withColumn("is_month_end", F.last_day("full_date") == F.col("full_date"))
        .withColumn("is_leap_year", F.expr("(year(full_date) % 400 = 0) OR (year(full_date) % 4 = 0 AND year(full_date) % 100 <> 0)"))
    )

    return prepared.select(
        "date_key",
        "full_date",
        "day_of_month",
        "day_of_week_number",
        "day_name",
        "day_short_name",
        "week_of_year",
        "month_number",
        "month_name",
        "month_short_name",
        "quarter_number",
        "quarter_name",
        "year_number",
        "year_month",
        "is_weekend",
        "is_month_start",
        "is_month_end",
        "is_leap_year",
    )