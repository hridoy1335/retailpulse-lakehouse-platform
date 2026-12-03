# ============================================================
# RetailPulse Gold - Deterministic surrogate-key helpers
# ============================================================
"""Deterministic key expressions shared by Gold dimensions and facts.

Entity keys are namespaced strings derived from canonical business keys.
They are stable across pipeline refreshes and full rebuilds as long as the
source business key remains stable. These are warehouse-facing surrogate
identifiers, while the original business keys remain in separate columns.

Type 2 version keys require an immutable source version token. Do not pass
current_timestamp(), ingestion timestamps, or random values as version tokens.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F


def normalized_business_key(column_name: str, *, lowercase: bool = False) -> Column:
    """Return a trimmed string business key, optionally normalized to lower case."""
    value = F.trim(F.col(column_name).cast("string"))
    if lowercase:
        value = F.lower(value)
    return F.when(
        value.isNotNull() & (F.length(value) > 0), value
    ).otherwise(F.lit(None).cast("string"))


def deterministic_entity_key(
    namespace: str,
    business_key_column: str,
    *,
    lowercase: bool = False,
) -> Column:
    """Build a stable namespaced key such as CUST~<customer_id>."""
    if not namespace or "~" in namespace:
        raise ValueError("namespace must be non-empty and cannot contain '~'.")

    business_key = normalized_business_key(
        business_key_column,
        lowercase=lowercase,
    )
    return F.when(
        business_key.isNotNull(),
        F.concat(F.lit(f"{namespace}~"), business_key),
    ).otherwise(F.lit(None).cast("string"))


def deterministic_version_key(
    namespace: str,
    business_key_column: str,
    version_token_column: str,
    *,
    lowercase_business_key: bool = False,
) -> Column:
    """Build a stable Type 2 version key from entity identity + immutable version.

    Example: CUST~<customer_id>~V~<source_sequence_token>.
    The caller must provide a source-controlled, immutable version token.
    """
    if not namespace or "~" in namespace:
        raise ValueError("namespace must be non-empty and cannot contain '~'.")

    business_key = normalized_business_key(
        business_key_column,
        lowercase=lowercase_business_key,
    )
    version_token = F.trim(F.col(version_token_column).cast("string"))
    valid_version = version_token.isNotNull() & (F.length(version_token) > 0)

    return F.when(
        business_key.isNotNull() & valid_version,
        F.concat(
            F.lit(f"{namespace}~"),
            business_key,
            F.lit("~V~"),
            version_token,
        ),
    ).otherwise(F.lit(None).cast("string"))


def deterministic_date_key(date_column: str) -> Column:
    """Return the conventional integer date key YYYYMMDD."""
    return F.date_format(F.to_date(F.col(date_column)), "yyyyMMdd").cast("int")