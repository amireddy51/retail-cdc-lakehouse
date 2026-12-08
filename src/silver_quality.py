# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 6 — Duplicate Business Key Validation
#
# Purpose:
# - Identify duplicate business keys.
# - Reject ambiguous initial records.
# - Prevent duplicate keys from reaching Silver tables.
# - Validate target business-key uniqueness.
# ============================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_duplicate_keys(
    df: DataFrame,
    key: str,
) -> DataFrame:
    """Flag all records associated with duplicate business keys."""

    duplicate_keys = (
        df.filter(F.col(key).isNotNull())
        .groupBy(key)
        .agg(F.count("*").alias("_key_count"))
        .filter(F.col("_key_count") > 1)
        .select(key)
        .withColumn("_duplicate_key", F.lit(True))
    )

    return (
        df.join(duplicate_keys, on=key, how="left")
        .withColumn(
            "_dq_errors",
            F.when(
                F.col("_duplicate_key").isNotNull(),
                F.concat(
                    F.col("_dq_errors"),
                    F.array(F.lit("DUPLICATE_BUSINESS_KEY")),
                ),
            ).otherwise(F.col("_dq_errors")),
        )
        .drop("_duplicate_key")
    )


def assert_unique_key(
    df: DataFrame,
    key: str,
) -> None:
    """Fail processing when target business keys are not unique."""

    invalid_keys = (
        df.groupBy(key)
        .agg(F.count("*").alias("_key_count"))
        .filter(
            F.col(key).isNull()
            | (F.col("_key_count") > 1)
        )
        .limit(1)
        .count()
    )

    if invalid_keys:
        raise ValueError(
            f"Business-key integrity violation: {key}"
        )
 # ============================================================
# Phase 3 — Silver Layer Implementation
# Step 8 — Referential Integrity Validation
#
# Purpose:
# - Validate customer and product references.
# - Identify orders with missing parent records.
# - Preserve existing data-quality errors.
# - Prevent orphan records from entering Silver.
# ============================================================


def validate_order_references(
    orders: DataFrame,
    customers: DataFrame,
    products: DataFrame,
) -> DataFrame:
    """Validate order references against accepted parent records."""

    customer_keys = (
        customers.select("customer_id")
        .distinct()
        .withColumn("_customer_exists", F.lit(True))
    )

    product_keys = (
        products.select("product_id")
        .distinct()
        .withColumn("_product_exists", F.lit(True))
    )

    return (
        orders
        .join(customer_keys, on="customer_id", how="left")
        .join(product_keys, on="product_id", how="left")
        .withColumn(
            "_dq_errors",
            F.concat(
                F.col("_dq_errors"),
                F.filter(
                    F.array(
                        F.when(
                            F.col("customer_id").isNotNull()
                            & F.col("_customer_exists").isNull(),
                            F.lit("CUSTOMER_NOT_FOUND"),
                        ),
                        F.when(
                            F.col("product_id").isNotNull()
                            & F.col("_product_exists").isNull(),
                            F.lit("PRODUCT_NOT_FOUND"),
                        ),
                    ),
                    lambda error: error.isNotNull(),
                ),
            ),
        )
        .drop("_customer_exists", "_product_exists")
    )