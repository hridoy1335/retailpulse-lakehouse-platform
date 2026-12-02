# Databricks notebook source
# ============================================================
# RetailPulse - Centralized Neon Silver Quarantine
# Output: <environment catalog>.ops.silver_quarantine_neon
# Type: Materialized View
# ============================================================

import sys
from pathlib import Path

from pyspark import pipelines as dp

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

from retailpulse.silver.common.quality_rules import QUARANTINE_TABLE_PROPERTIES
from retailpulse.silver.common.transformations import union_all_by_name

CATALOG = spark.conf.get("spark.retailpulse.catalog").strip().lower()
OPS_SCHEMA = spark.conf.get("spark.retailpulse.ops_schema", "ops").strip().lower()
QUARANTINE_TABLE = f"{CATALOG}.{OPS_SCHEMA}.silver_quarantine_neon"


@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment=(
        "Centralized quarantine for invalid Neon Bronze records rejected "
        "by critical Silver data-quality rules. Bronze remains the replay source."
    ),
    table_properties=QUARANTINE_TABLE_PROPERTIES,
)
def silver_quarantine_neon():
    return union_all_by_name([
        spark.read.table("q_neon_customers"),
        spark.read.table("q_neon_products"),
        spark.read.table("q_neon_sellers"),
        spark.read.table("q_neon_category_translation"),
        spark.read.table("q_neon_geolocation"),
        spark.read.table("q_neon_orders"),
        spark.read.table("q_neon_order_items"),
        spark.read.table("q_neon_order_payments"),
        spark.read.table("q_neon_order_reviews"),
    ])