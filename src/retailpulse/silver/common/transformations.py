# Databricks notebook source
# ============================================================
# RetailPulse - Shared Silver transformation helpers
#
# This module contains pure DataFrame helpers only. It does not
# read secrets, make network calls, or write tables.
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def with_raw_record_json(df):
    """Preserve the pre-transformation Bronze row as JSON for quarantine."""
    payload_columns = [F.col(column_name) for column_name in df.columns]
    return df.withColumn(
        "_raw_record_json",
        F.to_json(
            F.struct(*payload_columns),
            options={"ignoreNullFields": "false"},
        ),
    )


def normalize_text_columns(df, columns, lower_columns=None, upper_columns=None):
    """Trim selected strings; optionally normalize case for selected fields."""
    lower_columns = set(lower_columns or [])
    upper_columns = set(upper_columns or [])
    result = df
    for column_name in columns:
        if column_name not in result.columns:
            continue
        cleaned = F.trim(F.col(column_name).cast("string"))
        if column_name in lower_columns:
            cleaned = F.lower(cleaned)
        elif column_name in upper_columns:
            cleaned = F.upper(cleaned)
        result = result.withColumn(column_name, cleaned)
    return result


def exclude_duplicate_key_groups(df, key_columns):
    """Remove all rows belonging to a duplicated source primary-key group."""
    group_window = Window.partitionBy(*[F.col(c) for c in key_columns])
    return (
        df.withColumn("_source_pk_group_count", F.count(F.lit(1)).over(group_window))
        .filter(F.col("_source_pk_group_count") == 1)
        .drop("_source_pk_group_count")
    )


def parse_iso_timestamp(df, source_column, output_column=None):
    """Parse ISO-8601 timestamp text while preserving the original text column."""
    output_column = output_column or source_column
    return df.withColumn(output_column, F.to_timestamp(F.col(source_column)))


def union_all_by_name(dataframes):
    """Union a non-empty list of DataFrames with a consistent schema."""
    if not dataframes:
        raise ValueError("At least one DataFrame is required for union.")
    result = dataframes[0]
    for next_df in dataframes[1:]:
        result = result.unionByName(next_df, allowMissingColumns=False)
    return result