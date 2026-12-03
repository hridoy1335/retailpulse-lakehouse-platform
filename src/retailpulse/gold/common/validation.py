# RetailPulse Gold shared data-quality helpers.
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

GOLD_RULE_SET_VERSION = "retailpulse_gold_dq_v3"
GOLD_TABLE_PROPERTIES = {
    "retailpulse.layer": "gold",
    "retailpulse.rule_set_version": GOLD_RULE_SET_VERSION,
    "retailpulse.key_strategy": "deterministic_namespaced",
    "pipelines.autoOptimize.managed": "true",
}

def retain_unique_business_key_groups(df: DataFrame, key_columns: list[str]) -> DataFrame:
    """Fail closed: exclude every row in any duplicated business-key group."""
    if not key_columns:
        raise ValueError("At least one business-key column is required.")
    window = Window.partitionBy(*[F.col(c) for c in key_columns])
    return (df.withColumn("_gold_key_group_count", F.count(F.lit(1)).over(window))
              .filter(F.col("_gold_key_group_count") == 1)
              .drop("_gold_key_group_count"))

def simulation_flag(df: DataFrame) -> DataFrame:
    """Identify synthetic messages without confusing them with source truth."""
    simulated = F.lit(False)
    if "simulation_run_id" in df.columns:
        simulated = F.col("simulation_run_id").isNotNull()
    if "producer" in df.columns:
        simulated = simulated | F.lower(F.coalesce(F.col("producer"), F.lit(""))).contains("simulator")
    return df.withColumn("is_simulated", simulated.cast("boolean"))

# Physical Kafka identity (kafka_record_key from topic/partition/offset) intentionally lives
# in the silver streaming tables only; Gold facts are business-facing and keep event_id as
# the sole event identity (rule set v3).