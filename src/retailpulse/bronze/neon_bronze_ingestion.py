# Databricks notebook source
# ============================================================
# RetailPulse - Neon PostgreSQL to Bronze Delta Ingestion
#
# One Python source file for DEV / QA / PROD.
# Environment values are supplied automatically by the DAB Job.
#
# Source: Neon PostgreSQL (read-only)
# Source schema: olist
# Target: Unity Catalog Bronze Delta tables
# Metadata: Unity Catalog Ops Delta tables
#
# Incremental strategy:
#   - orders: order_purchase_timestamp + configured lookback
#   - order_reviews: review_creation_date + configured lookback
#   - related entities/children: selected orders in the order window
#   - category_translation: full daily reference snapshot
#   - geolocation: daily snapshot for ZIP prefixes used by sampled orders
#
# Sampling:
#   - Deterministic PostgreSQL hash of order_id
#   - DEV: 10 buckets, QA: 30 buckets, PROD: all 100 buckets
#   - The selected order IDs are persisted in Ops.sample_membership
#
# IMPORTANT:
#   This design assumes insert-only source data and business timestamps
#   reasonably close to insertion time. No source-side columns are added.
# ============================================================

from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, unquote, parse_qsl, urlencode
from uuid import uuid4
import re

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType,
)
from pyspark.storagelevel import StorageLevel


# ------------------------------------------------------------
# 1. READ JOB PARAMETERS
# ------------------------------------------------------------

REQUIRED_PARAMETERS = [
    "environment",
    "catalog_name",
    "bronze_schema_name",
    "ops_schema_name",
    "sample_percentage",
    "secret_scope_name",
]

job_parameters = {}
for parameter_name in REQUIRED_PARAMETERS:
    try:
        job_parameters[parameter_name] = dbutils.widgets.get(parameter_name).strip()
    except Exception:
        raise RuntimeError(
            f"Required Job parameter '{parameter_name}' is missing. "
            "Run this file through the RetailPulse Neon ingestion Job."
        ) from None

ENVIRONMENT = job_parameters["environment"].lower()
CATALOG = job_parameters["catalog_name"].lower()
BRONZE_SCHEMA = job_parameters["bronze_schema_name"].lower()
OPS_SCHEMA = job_parameters["ops_schema_name"].lower()
SAMPLE_PERCENTAGE = int(job_parameters["sample_percentage"])
SECRET_SCOPE = job_parameters["secret_scope_name"]

ENVIRONMENT_CONFIG = {
    "dev": {
        "catalog": "retail_pulse_dev",
        "sample_percentage": 10,
        "secret_scope": "retailpulse-dev-ingestion",
    },
    "qa": {
        "catalog": "retail_pulse_qa",
        "sample_percentage": 30,
        "secret_scope": "retailpulse-qa-ingestion",
    },
    "prod": {
        "catalog": "retail_pulse",
        "sample_percentage": 100,
        "secret_scope": "retailpulse-prod-ingestion",
    },
}

if ENVIRONMENT not in ENVIRONMENT_CONFIG:
    raise ValueError(f"Unsupported RetailPulse environment: {ENVIRONMENT}")

EXPECTED = ENVIRONMENT_CONFIG[ENVIRONMENT]
if (
    CATALOG != EXPECTED["catalog"]
    or BRONZE_SCHEMA != "bronze"
    or OPS_SCHEMA != "ops"
    or SAMPLE_PERCENTAGE != EXPECTED["sample_percentage"]
    or SECRET_SCOPE != EXPECTED["secret_scope"]
):
    raise ValueError(
        f"Job parameters do not match the {ENVIRONMENT.upper()} configuration."
    )

for identifier in (CATALOG, BRONZE_SCHEMA, OPS_SCHEMA):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", identifier):
        raise ValueError(f"Invalid Unity Catalog identifier: {identifier}")

spark.conf.set("spark.sql.session.timeZone", "UTC")

RUN_ID = str(uuid4())
RUN_STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)

BRONZE_FQN = f"{CATALOG}.{BRONZE_SCHEMA}"
OPS_FQN = f"{CATALOG}.{OPS_SCHEMA}"

print("=" * 72)
print("RETAILPULSE NEON BRONZE INGESTION")
print("=" * 72)
print(f"Environment       : {ENVIRONMENT}")
print(f"Catalog           : {CATALOG}")
print(f"Bronze schema     : {BRONZE_SCHEMA}")
print(f"Ops schema        : {OPS_SCHEMA}")
print(f"Sample percentage : {SAMPLE_PERCENTAGE}%")
print(f"Run ID            : {RUN_ID}")


# ------------------------------------------------------------
# 2. VALIDATE OPS METADATA TABLES AND SOURCE REGISTRY
# ------------------------------------------------------------

OPS_TABLES = [
    "ingestion_table_registry",
    "ingestion_watermarks",
    "ingestion_run_audit",
    "sample_membership",
]

for ops_table in OPS_TABLES:
    try:
        spark.table(f"{OPS_FQN}.{ops_table}").limit(0).collect()
    except Exception as exc:
        raise RuntimeError(
            f"Required Ops table is missing or inaccessible: "
            f"{OPS_FQN}.{ops_table}. Run initialize_ops_metadata.py first. "
            f"Error type: {type(exc).__name__}"
        ) from None

registry_rows = (
    spark.table(f"{OPS_FQN}.ingestion_table_registry")
    .where(
        (F.col("environment") == ENVIRONMENT)
        & (F.col("source_system") == "neon_postgres")
        & (F.col("is_active") == F.lit(True))
    )
    .collect()
)

EXPECTED_SOURCE_TABLES = {
    "customers",
    "products",
    "sellers",
    "category_translation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "geolocation",
}

REGISTRY = {row["source_table"]: row.asDict() for row in registry_rows}
registered_tables = set(REGISTRY)

if registered_tables != EXPECTED_SOURCE_TABLES:
    raise RuntimeError(
        "Neon source registry does not contain exactly the expected nine tables. "
        f"Missing={sorted(EXPECTED_SOURCE_TABLES - registered_tables)}, "
        f"unexpected={sorted(registered_tables - EXPECTED_SOURCE_TABLES)}"
    )

print("PASS: Four Ops metadata tables are available.")
print("PASS: Nine Neon source tables are registered.")


# ------------------------------------------------------------
# 3. READ NEON CONNECTION SECRET AND BUILD JDBC URL
# ------------------------------------------------------------

raw_neon_url = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key="NEON_CONSUMER_DATABASE_URL",
).strip()

parsed_url = urlsplit(raw_neon_url)
if parsed_url.scheme not in ("postgres", "postgresql"):
    raise ValueError("NEON_CONSUMER_DATABASE_URL must be a PostgreSQL URL.")
if not parsed_url.hostname or not parsed_url.username or not parsed_url.password:
    raise ValueError("Neon connection URL is missing host or credentials.")

NEON_HOST = parsed_url.hostname
NEON_DATABASE = unquote(parsed_url.path.lstrip("/"))
NEON_USERNAME = unquote(parsed_url.username)
NEON_PASSWORD = unquote(parsed_url.password)
NEON_PORT = parsed_url.port or 5432

jdbc_query_parameters = dict(parse_qsl(parsed_url.query, keep_blank_values=True))
jdbc_query_parameters.setdefault("sslmode", "require")
JDBC_URL = (
    f"jdbc:postgresql://{NEON_HOST}:{NEON_PORT}{parsed_url.path}?"
    f"{urlencode(jdbc_query_parameters)}"
)


def read_neon(sql_query):
    """Execute a read-only SQL query against Neon through JDBC."""
    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "org.postgresql.Driver")
        .option("user", NEON_USERNAME)
        .option("password", NEON_PASSWORD)
        .option("dbtable", f"({sql_query}) AS retailpulse_source")
        .option("fetchsize", "5000")
        .option("queryTimeout", "180")
        .load()
    )


print(f"Neon database     : {NEON_DATABASE}")
print(f"Neon host         : {NEON_HOST}")
print("Neon secret       : retrieved; value not displayed")


# ------------------------------------------------------------
# 4. COMMON SQL / WATERMARK HELPERS
# ------------------------------------------------------------

SAMPLE_VERSION = "postgres_hashtextextended_seed0_v1"


def timestamp_literal(value):
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return "TIMESTAMP '" + value.strftime("%Y-%m-%d %H:%M:%S.%f") + "'"


def get_watermark(source_table):
    row = spark.sql(f"""
        SELECT last_successful_watermark
        FROM {OPS_FQN}.ingestion_watermarks
        WHERE environment = '{ENVIRONMENT}'
          AND source_table = '{source_table}'
    """).first()
    return row["last_successful_watermark"] if row else None


def get_last_snapshot_at(source_table):
    row = spark.sql(f"""
        SELECT last_snapshot_at
        FROM {OPS_FQN}.ingestion_watermarks
        WHERE environment = '{ENVIRONMENT}'
          AND source_table = '{source_table}'
    """).first()
    return row["last_snapshot_at"] if row else None


def order_sample_bucket(alias="o"):
    # Same PostgreSQL expression is used in every environment.
    # Remainder normalization ensures a bucket between 0 and 99.
    return (
        f"(((hashtextextended({alias}.order_id::text, 0) % 100) "
        "+ 100) % 100)::int"
    )


def selected_order_predicate(alias="o"):
    if SAMPLE_PERCENTAGE == 100:
        return "TRUE"
    return f"{order_sample_bucket(alias)} < {SAMPLE_PERCENTAGE}"


def order_window_predicate(alias, watermark, lookback_hours):
    predicates = [selected_order_predicate(alias)]
    if watermark is not None:
        cutoff = watermark - timedelta(hours=int(lookback_hours))
        predicates.append(
            f"{alias}.order_purchase_timestamp >= {timestamp_literal(cutoff)}"
        )
    return " AND ".join(predicates)


def review_window_predicate(alias, watermark, lookback_hours):
    if watermark is None:
        return "TRUE"
    cutoff = watermark - timedelta(hours=int(lookback_hours))
    return (
        f"{alias}.review_creation_date >= {timestamp_literal(cutoff)}"
    )


def fetch_source_max_timestamp(table_name, column_name):
    result = read_neon(
        f"SELECT MAX({column_name}) AS max_value FROM olist.{table_name}"
    ).first()
    return result["max_value"] if result else None


# ------------------------------------------------------------
# 5. BUILD SOURCE QUERIES
# ------------------------------------------------------------

def build_source_query(table_name, watermark, lookback_hours):
    order_filter = order_window_predicate("o", watermark, lookback_hours)

    selected_orders = f"""
        SELECT o.order_id, o.customer_id
        FROM olist.orders o
        WHERE {order_filter}
    """

    if table_name == "orders":
        return f"""
            SELECT
                o.*,
                {order_sample_bucket('o')} AS _sample_bucket
            FROM olist.orders o
            WHERE {order_filter}
        """

    if table_name == "customers":
        return f"""
            SELECT DISTINCT c.*
            FROM olist.customers c
            INNER JOIN ({selected_orders}) so
                ON c.customer_id = so.customer_id
        """

    if table_name == "products":
        return f"""
            SELECT DISTINCT p.*
            FROM olist.products p
            INNER JOIN olist.order_items oi
                ON p.product_id = oi.product_id
            INNER JOIN ({selected_orders}) so
                ON oi.order_id = so.order_id
        """

    if table_name == "sellers":
        return f"""
            SELECT DISTINCT s.*
            FROM olist.sellers s
            INNER JOIN olist.order_items oi
                ON s.seller_id = oi.seller_id
            INNER JOIN ({selected_orders}) so
                ON oi.order_id = so.order_id
        """

    if table_name == "order_items":
        return f"""
            SELECT oi.*
            FROM olist.order_items oi
            INNER JOIN ({selected_orders}) so
                ON oi.order_id = so.order_id
        """

    if table_name == "order_payments":
        return f"""
            SELECT op.*
            FROM olist.order_payments op
            INNER JOIN ({selected_orders}) so
                ON op.order_id = so.order_id
        """

    if table_name == "order_reviews":
        review_watermark = watermark
        review_filter = review_window_predicate(
            "r", review_watermark, lookback_hours
        )
        return f"""
            SELECT r.*
            FROM olist.order_reviews r
            INNER JOIN (
                SELECT o.order_id
                FROM olist.orders o
                WHERE {selected_order_predicate('o')}
            ) selected
                ON r.order_id = selected.order_id
            WHERE {review_filter}
        """

    if table_name == "category_translation":
        # This is a small reference table. Load the full snapshot.
        return "SELECT * FROM olist.category_translation"

    if table_name == "geolocation":
        # Keep only ZIP prefixes used by customers/sellers in the
        # selected order cohort. This avoids copying the entire large
        # geolocation source into every sampled environment.
        return f"""
            WITH selected_zip_prefixes AS (
                SELECT DISTINCT c.customer_zip_code_prefix AS zip_code_prefix
                FROM olist.customers c
                INNER JOIN (
                    SELECT o.order_id, o.customer_id
                    FROM olist.orders o
                    WHERE {selected_order_predicate('o')}
                ) so ON c.customer_id = so.customer_id
                WHERE c.customer_zip_code_prefix IS NOT NULL

                UNION

                SELECT DISTINCT s.seller_zip_code_prefix AS zip_code_prefix
                FROM olist.sellers s
                INNER JOIN olist.order_items oi
                    ON s.seller_id = oi.seller_id
                INNER JOIN (
                    SELECT o.order_id
                    FROM olist.orders o
                    WHERE {selected_order_predicate('o')}
                ) so ON oi.order_id = so.order_id
                WHERE s.seller_zip_code_prefix IS NOT NULL
            )
            SELECT DISTINCT g.*
            FROM olist.geolocation g
            INNER JOIN selected_zip_prefixes z
                ON g.zip_code_prefix = z.zip_code_prefix
        """

    raise ValueError(f"Unsupported Neon source table: {table_name}")


# ------------------------------------------------------------
# 6. SAMPLE MEMBERSHIP: PERSIST SELECTED ORDER IDS
# ------------------------------------------------------------

def persist_sample_membership(orders_df):
    membership_df = (
        orders_df
        .select(
            F.col("order_id").cast("string").alias("order_id"),
            F.col("_sample_bucket").cast("int").alias("sample_bucket"),
        )
        .dropDuplicates(["order_id"])
        .withColumn("environment", F.lit(ENVIRONMENT))
        .withColumn("sample_percentage", F.lit(SAMPLE_PERCENTAGE))
        .withColumn("sample_version", F.lit(SAMPLE_VERSION))
        .withColumn("first_seen_at", F.current_timestamp())
        .withColumn("last_seen_at", F.current_timestamp())
        .select(
            "environment",
            "order_id",
            "sample_bucket",
            "sample_percentage",
            "sample_version",
            "first_seen_at",
            "last_seen_at",
        )
    )

    # Do not silently change the sampling algorithm after membership
    # has been recorded. Such a change requires an explicit migration.
    existing_versions = [
        row["sample_version"]
        for row in (
            spark.table(f"{OPS_FQN}.sample_membership")
            .where(F.col("environment") == ENVIRONMENT)
            .select("sample_version")
            .distinct()
            .collect()
        )
    ]
    if existing_versions and any(v != SAMPLE_VERSION for v in existing_versions):
        raise RuntimeError(
            "Stored sample membership uses a different sample version. "
            "Do not overwrite it automatically."
        )

    membership_df.createOrReplaceTempView("incoming_retailpulse_sample_membership")

    spark.sql(f"""
        MERGE INTO {OPS_FQN}.sample_membership AS target
        USING incoming_retailpulse_sample_membership AS source
        ON target.environment = source.environment
       AND target.order_id = source.order_id

        WHEN MATCHED THEN UPDATE SET
            target.last_seen_at = source.last_seen_at,
            target.sample_percentage = source.sample_percentage

        WHEN NOT MATCHED THEN INSERT (
            environment,
            order_id,
            sample_bucket,
            sample_percentage,
            sample_version,
            first_seen_at,
            last_seen_at
        )
        VALUES (
            source.environment,
            source.order_id,
            source.sample_bucket,
            source.sample_percentage,
            source.sample_version,
            source.first_seen_at,
            source.last_seen_at
        )
    """)


# ------------------------------------------------------------
# 7. BRONZE DELTA WRITE / PRIMARY-KEY MERGE
# ------------------------------------------------------------

def write_bronze_table(source_df, table_name, primary_keys):
    target_fqn = f"{BRONZE_FQN}.{table_name}"

    if "_sample_bucket" in source_df.columns:
        source_df = source_df.drop("_sample_bucket")

    deduplicated_df = source_df.dropDuplicates(primary_keys)

    bronze_df = (
        deduplicated_df
        .withColumn("ingest_at", F.current_timestamp())
        .withColumn("ingest_run_id", F.lit(RUN_ID))
        .withColumn("source_system", F.lit("neon_postgres"))
        .withColumn("source_table", F.lit(table_name))
    ).persist(StorageLevel.MEMORY_AND_DISK)

    try:
        rows_after_deduplication = bronze_df.count()
        target_exists = spark.catalog.tableExists(target_fqn)

        if not target_exists:
            (
                bronze_df.write
                .format("delta")
                # Append creates the Delta table when it does not yet exist.
                # This avoids the unsupported "errorifexists" mode in this runtime.
                .mode("append")
                .saveAsTable(target_fqn)
            )
            inserted_rows = rows_after_deduplication
            print(f"CREATED Delta table: {target_fqn}")
        else:
            target_columns = set(spark.table(target_fqn).columns)
            incoming_columns = set(bronze_df.columns)

            if target_columns != incoming_columns:
                raise RuntimeError(
                    f"Schema mismatch for {target_fqn}. "
                    f"Target-only columns={sorted(target_columns - incoming_columns)}; "
                    f"Incoming-only columns={sorted(incoming_columns - target_columns)}. "
                    "Review schema changes before ingestion."
                )

            merge_condition = " AND ".join(
                [f"target.`{key}` = source.`{key}`" for key in primary_keys]
            )

            delta_target = DeltaTable.forName(spark, target_fqn)
            (
                delta_target.alias("target")
                .merge(bronze_df.alias("source"), merge_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )

            metrics_row = (
                DeltaTable.forName(spark, target_fqn)
                .history(1)
                .select("operationMetrics")
                .first()
            )
            metrics = metrics_row["operationMetrics"] if metrics_row else {}
            inserted_rows = int(metrics.get("numTargetRowsInserted", 0))

            print(f"MERGED Delta table: {target_fqn}")

        return rows_after_deduplication, inserted_rows

    finally:
        bronze_df.unpersist()


# ------------------------------------------------------------
# 8. WATERMARK AND SNAPSHOT STATE MANAGEMENT
# ------------------------------------------------------------

def update_success_state(source_table, watermark_after=None, is_snapshot=False):
    if watermark_after is None:
        watermark_assignment = "last_successful_watermark"
    else:
        watermark_assignment = (
            "CASE WHEN last_successful_watermark IS NULL "
            f"OR last_successful_watermark < {timestamp_literal(watermark_after)} "
            f"THEN {timestamp_literal(watermark_after)} "
            "ELSE last_successful_watermark END"
        )

    snapshot_assignment = (
        "current_timestamp()" if is_snapshot else "last_snapshot_at"
    )

    safe_table = source_table.replace("'", "''")
    spark.sql(f"""
        UPDATE {OPS_FQN}.ingestion_watermarks
        SET
            last_successful_watermark = {watermark_assignment},
            last_successful_run_id = '{RUN_ID}',
            last_success_at = current_timestamp(),
            last_snapshot_at = {snapshot_assignment},
            updated_at = current_timestamp()
        WHERE environment = '{ENVIRONMENT}'
          AND source_table = '{safe_table}'
    """)


# ------------------------------------------------------------
# 9. WRITE OPS AUDIT RECORDS
# ------------------------------------------------------------

AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("environment", StringType(), False),
    StructField("source_system", StringType(), False),
    StructField("source_table", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("load_type", StringType(), False),
    StructField("run_started_at", TimestampType(), False),
    StructField("run_completed_at", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("watermark_before", TimestampType(), True),
    StructField("watermark_after", TimestampType(), True),
    StructField("source_rows_read", LongType(), False),
    StructField("rows_after_sampling", LongType(), False),
    StructField("rows_inserted", LongType(), False),
    StructField("error_message", StringType(), True),
])


def redact_error(error):
    message = str(error)
    for secret_value in (raw_neon_url, JDBC_URL, NEON_PASSWORD, NEON_USERNAME):
        if secret_value:
            message = message.replace(secret_value, "<REDACTED>")
    return message[:2000]


def write_audit(
    source_table,
    load_type,
    status,
    watermark_before=None,
    watermark_after=None,
    source_rows_read=0,
    rows_after_sampling=0,
    rows_inserted=0,
    error_message=None,
):
    target_table = f"{CATALOG}.{BRONZE_SCHEMA}.{source_table}"
    completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
    audit_values = [(
        RUN_ID,
        ENVIRONMENT,
        "neon_postgres",
        source_table,
        target_table,
        load_type,
        RUN_STARTED_AT,
        completed_at,
        status,
        watermark_before,
        watermark_after,
        int(source_rows_read),
        int(rows_after_sampling),
        int(rows_inserted),
        redact_error(error_message) if error_message else None,
    )]
    audit_df = spark.createDataFrame(audit_values, AUDIT_SCHEMA)
    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(f"{OPS_FQN}.ingestion_run_audit")
    )


# ------------------------------------------------------------
# 10. DETERMINE SOURCE WATERMARK MAXIMUMS
# ------------------------------------------------------------

print("\nReading source timestamp maximums...")
MAX_ORDER_TIMESTAMP = fetch_source_max_timestamp(
    "orders", "order_purchase_timestamp"
)
MAX_REVIEW_TIMESTAMP = fetch_source_max_timestamp(
    "order_reviews", "review_creation_date"
)

print("Latest order timestamp:", MAX_ORDER_TIMESTAMP)
print("Latest review timestamp:", MAX_REVIEW_TIMESTAMP)


# ------------------------------------------------------------
# 11. SNAPSHOT SCHEDULE CHECK
# ------------------------------------------------------------

def snapshot_due(source_table, snapshot_interval_hours):
    last_snapshot = get_last_snapshot_at(source_table)
    if last_snapshot is None:
        return True
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    return (now_utc - last_snapshot) >= timedelta(
        hours=int(snapshot_interval_hours)
    )


# ------------------------------------------------------------
# 12. PROCESS ONE REGISTERED SOURCE TABLE
# ------------------------------------------------------------

def process_source_table(registry_entry):
    source_table = registry_entry["source_table"]
    primary_keys = [
        key.strip()
        for key in registry_entry["primary_key_columns"].split(",")
        if key.strip()
    ]
    strategy = registry_entry["load_strategy"]
    lookback_hours = int(registry_entry["lookback_hours"] or 0)
    snapshot_interval_hours = int(
        registry_entry["snapshot_interval_hours"] or 24
    )

    if not primary_keys:
        raise RuntimeError(f"No primary key configured for {source_table}.")

    watermark_before = get_watermark(source_table)
    is_snapshot = strategy == "DAILY_SNAPSHOT"

    if is_snapshot and not snapshot_due(
        source_table, snapshot_interval_hours
    ):
        print(f"SKIPPED: {source_table}; daily snapshot is not due.")
        write_audit(
            source_table,
            "DAILY_SNAPSHOT",
            "SKIPPED",
            watermark_before=watermark_before,
        )
        return "SKIPPED"

    if is_snapshot:
        load_type = "DAILY_SNAPSHOT"
        watermark_after = None
    elif source_table == "order_reviews":
        load_type = "INITIAL" if watermark_before is None else "INCREMENTAL"
        watermark_after = MAX_REVIEW_TIMESTAMP
    else:
        load_type = "INITIAL" if watermark_before is None else "INCREMENTAL"
        watermark_after = MAX_ORDER_TIMESTAMP

    print("-" * 72)
    print(f"Source table : {source_table}")
    print(f"Load type    : {load_type}")
    print(f"Primary key  : {', '.join(primary_keys)}")

    source_df = None
    try:
        source_query = build_source_query(
            source_table,
            watermark_before,
            lookback_hours,
        )
        source_df = read_neon(source_query).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        source_rows_read = source_df.count()
        rows_after_sampling = source_rows_read

        print(f"Rows read after source filtering: {source_rows_read}")

        # Create or merge the sample manifest only after the order Bronze
        # write succeeds. Every environment applies the same hash formula.
        rows_after_dedup, rows_inserted = write_bronze_table(
            source_df,
            source_table,
            primary_keys,
        )

        if source_table == "orders" and source_rows_read > 0:
            persist_sample_membership(source_df)

        update_success_state(
            source_table,
            watermark_after=watermark_after,
            is_snapshot=is_snapshot,
        )

        write_audit(
            source_table,
            load_type,
            "SUCCESS",
            watermark_before=watermark_before,
            watermark_after=watermark_after,
            source_rows_read=source_rows_read,
            rows_after_sampling=rows_after_sampling,
            rows_inserted=rows_inserted,
        )

        print(
            f"PASS: {source_table} | "
            f"Read={source_rows_read} | "
            f"Deduplicated={rows_after_dedup} | "
            f"Inserted={rows_inserted}"
        )
        return "SUCCESS"

    except Exception as exc:
        message = redact_error(exc)
        try:
            write_audit(
                source_table,
                load_type,
                "FAILED",
                watermark_before=watermark_before,
                watermark_after=None,
                error_message=message,
            )
        except Exception as audit_exc:
            print(
                f"WARNING: Could not write failure audit for {source_table}: "
                f"{type(audit_exc).__name__}"
            )
        print(f"FAILED: {source_table}: {type(exc).__name__}: {message}")
        return "FAILED"

    finally:
        if source_df is not None:
            source_df.unpersist()


# ------------------------------------------------------------
# 13. PROCESS ALL NINE NEON TABLES
# ------------------------------------------------------------

print("\n" + "=" * 72)
print("STARTING NEON TO BRONZE INGESTION")
print("=" * 72)

RESULTS = {}
for table_name in [
    "orders",
    "customers",
    "products",
    "sellers",
    "order_items",
    "order_payments",
    "order_reviews",
    "category_translation",
    "geolocation",
]:
    RESULTS[table_name] = process_source_table(REGISTRY[table_name])


# ------------------------------------------------------------
# 14. FINAL VALIDATION AND RUN SUMMARY
# ------------------------------------------------------------

failed_tables = [
    table_name for table_name, status in RESULTS.items()
    if status == "FAILED"
]
completed_tables = [
    table_name for table_name, status in RESULTS.items()
    if status in ("SUCCESS", "SKIPPED")
]

print("\n" + "=" * 72)
print("RETAILPULSE NEON BRONZE INGESTION SUMMARY")
print("=" * 72)
print(f"Environment       : {ENVIRONMENT}")
print(f"Catalog           : {CATALOG}")
print(f"Run ID            : {RUN_ID}")
print(f"Completed tables  : {len(completed_tables)}/9")
print(f"Failed tables     : {len(failed_tables)}")

for table_name, status in RESULTS.items():
    print(f"{table_name:<24} {status}")

print("\nLatest run audit:")
display(
    spark.sql(f"""
        SELECT
            source_table,
            load_type,
            status,
            source_rows_read,
            rows_after_sampling,
            rows_inserted,
            watermark_before,
            watermark_after,
            error_message
        FROM {OPS_FQN}.ingestion_run_audit
        WHERE environment = '{ENVIRONMENT}'
          AND run_id = '{RUN_ID}'
        ORDER BY source_table
    """)
)

print("\nBronze table inventory:")
bronze_inventory = []
for table_name in sorted(EXPECTED_SOURCE_TABLES):
    table_fqn = f"{BRONZE_FQN}.{table_name}"
    if not spark.catalog.tableExists(table_fqn):
        bronze_inventory.append((table_name, "MISSING"))
        continue
    table_schema = set(spark.table(table_fqn).columns)
    required_metadata = {
        "ingest_at",
        "ingest_run_id",
        "source_system",
        "source_table",
    }
    if not required_metadata.issubset(table_schema):
        bronze_inventory.append((table_name, "METADATA_MISSING"))
    else:
        bronze_inventory.append((table_name, "READY"))

inventory_schema = StructType([
    StructField("bronze_table", StringType(), False),
    StructField("validation_status", StringType(), False),
])

display(
    spark.createDataFrame(bronze_inventory, inventory_schema)
)

if failed_tables:
    raise RuntimeError(
        "Neon Bronze ingestion completed with failures in: "
        + ", ".join(failed_tables)
        + ". Check Ops ingestion_run_audit for details."
    )

if len(completed_tables) != 9:
    raise RuntimeError(
        f"Expected nine completed source tables; got {len(completed_tables)}."
    )

print("\nNEON BRONZE INGESTION COMPLETED SUCCESSFULLY")