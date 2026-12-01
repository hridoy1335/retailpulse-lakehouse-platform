# Databricks notebook source
# ============================================================
# RetailPulse - Confluent Kafka to Bronze (Lakeflow Pipeline)
#
# One streaming source for the four RetailPulse Kafka topics.
# The topic column preserves source identity; raw key/value bytes
# are stored without JSON/Avro deserialization in the Bronze layer.
#
# Environments:
#   DEV  = deterministic 10% sample
#   QA   = deterministic 30% sample
#   PROD = 100% of events
#
# Offsets/checkpoints are managed by Lakeflow. Do not create a
# manual checkpoint path for this pipeline.
# ============================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ------------------------------------------------------------
# 1. PIPELINE CONFIGURATION
# ------------------------------------------------------------

ENVIRONMENT = spark.conf.get("spark.retailpulse.environment").strip().lower()
SAMPLE_PERCENTAGE = int(
    spark.conf.get("spark.retailpulse.sample_percentage")
)
SECRET_SCOPE = spark.conf.get("spark.retailpulse.secret_scope").strip()

BOOTSTRAP_KEY_NAME = spark.conf.get(
    "spark.retailpulse.kafka.bootstrap_key",
    "KAFKA_BOOTSTRAP_SERVERS",
).strip()
KAFKA_API_KEY_NAME = spark.conf.get(
    "spark.retailpulse.kafka.api_key_key",
    "KAFKA_API_KEY",
).strip()
KAFKA_API_SECRET_NAME = spark.conf.get(
    "spark.retailpulse.kafka.api_secret_key",
    "KAFKA_API_SECRET",
).strip()
MAX_OFFSETS_PER_TRIGGER = spark.conf.get(
    "spark.retailpulse.kafka.max_offsets_per_trigger",
    "5000",
).strip()

ENVIRONMENT_CONFIG = {
    "dev": {"sample_percentage": 10, "consumer_group": "retailpulse-dev-bronze"},
    "qa": {"sample_percentage": 30, "consumer_group": "retailpulse-qa-bronze"},
    "prod": {"sample_percentage": 100, "consumer_group": "retailpulse-prod-bronze"},
}

if ENVIRONMENT not in ENVIRONMENT_CONFIG:
    raise ValueError(f"Unsupported RetailPulse environment: {ENVIRONMENT}")

if SAMPLE_PERCENTAGE != ENVIRONMENT_CONFIG[ENVIRONMENT]["sample_percentage"]:
    raise ValueError(
        f"Invalid sample percentage for {ENVIRONMENT.upper()}: "
        f"expected {ENVIRONMENT_CONFIG[ENVIRONMENT]['sample_percentage']}, "
        f"received {SAMPLE_PERCENTAGE}."
    )

if not SECRET_SCOPE:
    raise ValueError("The RetailPulse Kafka secret scope is not configured.")

# Topic names are stored in the environment secret scope, not hardcoded.
# These configuration values are secret KEY NAMES only.
TOPIC_SECRET_KEY_NAMES = {
    "orders": spark.conf.get(
        "spark.retailpulse.kafka.topic.orders_key", "KAFKA_TOPIC_ORDERS"
    ).strip(),
    "inventory": spark.conf.get(
        "spark.retailpulse.kafka.topic.inventory_key", "KAFKA_TOPIC_INVENTORY"
    ).strip(),
    "shipments": spark.conf.get(
        "spark.retailpulse.kafka.topic.shipments_key", "KAFKA_TOPIC_SHIPMENTS"
    ).strip(),
    "customer_activity": spark.conf.get(
        "spark.retailpulse.kafka.topic.customer_activity_key",
        "KAFKA_TOPIC_CUSTOMER_ACTIVITY",
    ).strip(),
}


def get_required_secret(secret_key_name):
    value = dbutils.secrets.get(
        scope=SECRET_SCOPE,
        key=secret_key_name,
    ).strip()
    if not value:
        raise ValueError(
            f"Required secret '{secret_key_name}' is empty in scope '{SECRET_SCOPE}'."
        )
    return value


KAFKA_TOPICS = [
    get_required_secret(TOPIC_SECRET_KEY_NAMES[topic_key])
    for topic_key in ("orders", "inventory", "shipments", "customer_activity")
]

if len(set(KAFKA_TOPICS)) != 4:
    raise ValueError(
        "The four Kafka topic secrets must resolve to four distinct topic names."
    )

if any("," in topic_name for topic_name in KAFKA_TOPICS):
    raise ValueError("Kafka topic names must not contain commas.")

CONSUMER_GROUP_ID = ENVIRONMENT_CONFIG[ENVIRONMENT]["consumer_group"]
SAMPLE_VERSION = "kafka_topic_partition_offset_xxhash64_v1"


# ------------------------------------------------------------
# 2. RETRIEVE KAFKA SECRETS
# ------------------------------------------------------------
# Schema Registry credentials are deliberately not used here.
# Bronze stores raw bytes; Avro/JSON deserialization belongs in Silver.

BOOTSTRAP_SERVERS = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=BOOTSTRAP_KEY_NAME,
).strip()
KAFKA_API_KEY = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=KAFKA_API_KEY_NAME,
).strip()
KAFKA_API_SECRET = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=KAFKA_API_SECRET_NAME,
).strip()

if not BOOTSTRAP_SERVERS or not KAFKA_API_KEY or not KAFKA_API_SECRET:
    raise ValueError("One or more required Confluent Kafka secrets are empty.")

print("=" * 72)
print("RETAILPULSE KAFKA BRONZE PIPELINE")
print("=" * 72)
print(f"Environment          : {ENVIRONMENT.upper()}")
print(f"Topics               : {len(KAFKA_TOPICS)}")
print(f"Sample percentage    : {SAMPLE_PERCENTAGE}%")
print(f"Consumer group       : {CONSUMER_GROUP_ID}")
print(f"Max offsets/trigger  : {MAX_OFFSETS_PER_TRIGGER}")
print("Kafka credentials    : retrieved; values not displayed")


# ------------------------------------------------------------
# 3. KAFKA SOURCE OPTIONS
# ------------------------------------------------------------

JAAS_CONFIG = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule "
    "required "
    f'username="{KAFKA_API_KEY}" '
    f'password="{KAFKA_API_SECRET}";'
)

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": BOOTSTRAP_SERVERS,
    "subscribe": ",".join(KAFKA_TOPICS),
    "startingOffsets": "earliest",
    "maxOffsetsPerTrigger": MAX_OFFSETS_PER_TRIGGER,
    "includeHeaders": "true",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": JAAS_CONFIG,
    "kafka.group.id": CONSUMER_GROUP_ID,
}


# ------------------------------------------------------------
# 4. RAW KAFKA BRONZE STREAM
# ------------------------------------------------------------

@dp.table(
    name="kafka_events",
    comment=(
        "Raw RetailPulse Kafka events from orders, inventory, shipments, "
        "and customer_activity topics. Key/value remain binary in Bronze."
    ),
)
def kafka_events():
    raw_stream = (
        spark.readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .load()
    )

    # Deterministic, nested sampling based on the Kafka record identity.
    # The same topic/partition/offset receives the same bucket in every env.
    sampled_stream = (
        raw_stream
        .withColumn(
            "sample_bucket",
            F.pmod(
                F.xxhash64(
                    F.col("topic"),
                    F.col("partition"),
                    F.col("offset"),
                ),
                F.lit(100),
            ).cast("int"),
        )
        .filter(F.col("sample_bucket") < F.lit(SAMPLE_PERCENTAGE))
    )

    return sampled_stream.select(
        F.sha2(
            F.concat_ws(
                "|",
                F.col("topic"),
                F.col("partition").cast("string"),
                F.col("offset").cast("string"),
            ),
            256,
        ).alias("kafka_record_id"),
        F.col("key").alias("kafka_key"),
        F.col("value").alias("kafka_value"),
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias("kafka_timestamp_type"),
        F.col("headers").alias("kafka_headers"),
        F.col("sample_bucket"),
        F.lit(SAMPLE_PERCENTAGE).cast("int").alias("sample_percentage"),
        F.lit(SAMPLE_VERSION).alias("sample_version"),
        F.lit(ENVIRONMENT).alias("environment"),
        F.lit("confluent_kafka").alias("source_system"),
        F.current_timestamp().alias("ingest_at"),
    )