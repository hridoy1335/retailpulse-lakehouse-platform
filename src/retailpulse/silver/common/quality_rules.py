# Databricks notebook source
# ============================================================
# RetailPulse - Shared Silver data-quality rules & quarantine
#
# This module contains pure DataFrame helpers and table-property
# constants for Silver quality rules and Ops quarantine outputs.
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

RULE_SET_VERSION = "retailpulse_silver_dq_v1"

# Delta Lake / Lakeflow-managed optimization. Lakeflow manages the
# physical maintenance of pipeline tables; we do not run OPTIMIZE
# commands from dataset-definition functions.
SILVER_TABLE_PROPERTIES = {
    "retailpulse.layer": "silver",
    "retailpulse.rule_set_version": RULE_SET_VERSION,
    "pipelines.autoOptimize.managed": "true",
}
QUARANTINE_TABLE_PROPERTIES = {
    "retailpulse.layer": "ops_quarantine",
    "retailpulse.rule_set_version": RULE_SET_VERSION,
    "pipelines.autoOptimize.managed": "true",
}


def _violation_arrays(df, rules):
    """Build violation-code and detail arrays from named SQL predicates."""
    code_expressions = []
    detail_expressions = []
    for rule_name, rule_sql in rules.items():
        predicate = F.coalesce(F.expr(rule_sql), F.lit(False))
        failed = ~predicate
        code_expressions.append(F.when(failed, F.lit(rule_name)))
        detail_expressions.append(
            F.when(failed, F.lit(f"Rule failed: {rule_name}"))
        )

    codes = F.filter(F.array(*code_expressions), lambda value: value.isNotNull())
    details = F.filter(F.array(*detail_expressions), lambda value: value.isNotNull())
    return codes, details


def _business_key_json(df, business_key_columns):
    fields = [F.col(c).alias(c) for c in business_key_columns if c in df.columns]
    if not fields:
        return F.lit(None).cast("string")
    return F.to_json(F.struct(*fields), options={"ignoreNullFields": "false"})


def _source_record_id(df, source_id_columns):
    components = [
        F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
        for c in source_id_columns
    ]
    return F.concat_ws("||", *components)


def build_neon_quarantine(
    df,
    *,
    environment,
    source_table,
    source_id_columns,
    business_key_columns,
    hard_rules,
):
    """Return invalid Neon rows in the shared operational quarantine schema."""
    key_window = Window.partitionBy(*[F.col(c) for c in source_id_columns])
    prepared = df.withColumn(
        "_source_pk_group_count", F.count(F.lit(1)).over(key_window)
    )

    codes, details = _violation_arrays(prepared, hard_rules)
    duplicate = F.col("_source_pk_group_count") > 1
    codes = F.concat(
        codes,
        F.when(duplicate, F.array(F.lit("DUPLICATE_PRIMARY_KEY"))).otherwise(
            F.from_json(F.lit("[]"), "array<string>")
        ),
    )
    details = F.concat(
        details,
        F.when(
            duplicate,
            F.array(F.lit("More than one Bronze row has the same source primary key")),
        ).otherwise(F.from_json(F.lit("[]"), "array<string>")),
    )

    prepared = (
        prepared
        .withColumn("violation_codes", codes)
        .withColumn("violation_details", details)
        .filter(F.size(F.col("violation_codes")) > 0)
        .withColumn("source_record_id", _source_record_id(prepared, source_id_columns))
        .withColumn("business_key", _business_key_json(prepared, business_key_columns))
    )

    quarantine_id = F.sha2(
        F.concat_ws(
            "||",
            F.lit("neon_postgres"),
            F.lit(source_table),
            F.col("source_record_id"),
            F.lit(RULE_SET_VERSION),
            F.to_json(F.col("violation_codes")),
        ),
        256,
    )

    null_string = F.lit(None).cast("string")
    null_int = F.lit(None).cast("int")
    null_long = F.lit(None).cast("long")
    null_timestamp = F.lit(None).cast("timestamp")

    return prepared.select(
        quarantine_id.alias("quarantine_id"),
        F.lit(environment).alias("environment"),
        F.lit("neon_postgres").alias("source_system"),
        F.lit(source_table).alias("source_table"),
        F.col("source_record_id"),
        F.col("business_key"),
        F.col("violation_codes"),
        F.col("violation_details"),
        F.col("_raw_record_json").alias("record_payload_json"),
        F.col("ingest_at").cast("timestamp").alias("source_ingest_at"),
        F.col("ingest_run_id").cast("string").alias("source_run_id"),
        null_string.alias("kafka_topic"),
        null_int.alias("kafka_partition"),
        null_long.alias("kafka_offset"),
        null_timestamp.alias("kafka_timestamp"),
        null_int.alias("observed_schema_id"),
        null_string.alias("kafka_payload_base64"),
        F.lit(RULE_SET_VERSION).alias("rule_set_version"),
    )


def build_kafka_quarantine(
    df,
    *,
    environment,
    source_table,
    business_key_columns,
    hard_rules,
):
    """Return invalid Kafka rows in the shared operational quarantine schema."""
    codes, details = _violation_arrays(df, hard_rules)
    prepared = (
        df.withColumn("violation_codes", codes)
        .withColumn("violation_details", details)
        .filter(F.size(F.col("violation_codes")) > 0)
        .withColumn("source_record_id", F.col("kafka_record_id").cast("string"))
        .withColumn("business_key", _business_key_json(df, business_key_columns))
    )

    quarantine_id = F.sha2(
        F.concat_ws(
            "||",
            F.lit("confluent_kafka"),
            F.lit(source_table),
            F.col("source_record_id"),
            F.lit(RULE_SET_VERSION),
            F.to_json(F.col("violation_codes")),
        ),
        256,
    )

    return prepared.select(
        quarantine_id.alias("quarantine_id"),
        F.lit(environment).alias("environment"),
        F.lit("confluent_kafka").alias("source_system"),
        F.lit(source_table).alias("source_table"),
        F.col("source_record_id"),
        F.col("business_key"),
        F.col("violation_codes"),
        F.col("violation_details"),
        F.to_json(
            F.struct(*[F.col(c) for c in df.columns]),
            options={"ignoreNullFields": "false"},
        ).alias("record_payload_json"),
        F.col("ingest_at").cast("timestamp").alias("source_ingest_at"),
        F.lit(None).cast("string").alias("source_run_id"),
        F.col("kafka_topic").cast("string").alias("kafka_topic"),
        F.col("kafka_partition").cast("int").alias("kafka_partition"),
        F.col("kafka_offset").cast("long").alias("kafka_offset"),
        F.col("kafka_timestamp").cast("timestamp").alias("kafka_timestamp"),
        F.col("observed_schema_id").cast("int").alias("observed_schema_id"),
        F.col("kafka_payload_base64").cast("string").alias("kafka_payload_base64"),
        F.lit(RULE_SET_VERSION).alias("rule_set_version"),
    )