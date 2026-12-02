# Databricks notebook source
# ============================================================
# RetailPulse - Shared Confluent Kafka Avro decoder
#
# This module decodes Confluent wire-format Avro payloads from
# Bronze Kafka streaming tables.
# ============================================================

import json

from pyspark.sql import functions as F


def decode_confluent_kafka_topic_stream(
    *,
    spark_session,
    bronze_table,
    topic_name,
    expected_schema_id,
    avro_schema_text,
):
    """Read one Confluent topic from Bronze and decode its Avro payload.

    Confluent wire format: magic byte (1) + schema ID (4) + Avro payload.
    The expected schema ID is checked before decoding. Unknown schema IDs and
    permissive decode failures produce schema_decode_ok=False for quarantine.
    """
    from pyspark.sql.avro.functions import from_avro

    raw = (
        spark_session.readStream.table(bronze_table)
        .filter(F.col("topic") == F.lit(topic_name))
    )

    magic_byte = F.hex(F.substring(F.col("kafka_value"), 1, 1)) == F.lit("00")
    observed_schema_id = F.conv(
        F.hex(F.substring(F.col("kafka_value"), 2, 4)), 16, 10
    ).cast("int")
    payload = F.substring(
        F.col("kafka_value"),
        6,
        F.length(F.col("kafka_value")) - F.lit(5),
    )

    decode_allowed = (
        magic_byte
        & (F.length(F.col("kafka_value")) > F.lit(5))
        & (observed_schema_id == F.lit(int(expected_schema_id)))
    )
    decoded_value = F.when(
        decode_allowed,
        from_avro(payload, avro_schema_text, {"mode": "PERMISSIVE"}),
    )

    decoded = (
        raw
        .withColumn("observed_schema_id", observed_schema_id)
        .withColumn("_confluent_magic_byte_valid", magic_byte)
        .withColumn("_decoded", decoded_value)
    )

    schema_fields = [field["name"] for field in json.loads(avro_schema_text)["fields"]]
    base_columns = [
        F.col("kafka_record_id"),
        F.col("kafka_key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.col("kafka_headers"),
        F.col("sample_bucket"),
        F.col("sample_percentage"),
        F.col("sample_version"),
        F.col("environment"),
        F.col("source_system"),
        F.col("ingest_at"),
        F.col("observed_schema_id"),
        F.col("_confluent_magic_byte_valid"),
        F.col("_decoded").isNotNull().alias("schema_decode_ok"),
        F.base64(F.col("kafka_value")).alias("kafka_payload_base64"),
    ]
    decoded_columns = [F.col(f"_decoded.{field_name}").alias(field_name) for field_name in schema_fields]

    result = decoded.select(*base_columns, *decoded_columns)
    if "event_time" in result.columns:
        result = (
            result
            .withColumnRenamed("event_time", "event_time_raw")
            .withColumn("event_time", F.to_timestamp(F.col("event_time_raw")))
        )

    for optional_time_column in ("actual_delivery_time", "estimated_delivery_time"):
        if optional_time_column in result.columns:
            result = (
                result
                .withColumnRenamed(optional_time_column, f"{optional_time_column}_raw")
                .withColumn(
                    optional_time_column,
                    F.to_timestamp(F.col(f"{optional_time_column}_raw")),
                )
            )

    return result