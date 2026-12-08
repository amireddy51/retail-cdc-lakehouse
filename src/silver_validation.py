# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 4 — Business Data-Quality Validation
#
# Purpose:
# - Validate required business fields.
# - Validate business identifiers.
# - Validate quantity, price and order status.
# - Identify invalid records using native PySpark functions.
# - Preserve rejected records for downstream auditing.
# ============================================================

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


VALID_ORDER_STATUSES = (
    "PLACED",
    "SHIPPED",
    "COMPLETED",
    "CANCELLED",
)


def invalid_identifier(name: str) -> Column:
    column = F.col(name)

    return (
        column.isNull()
        | (F.length(F.trim(column)) == 0)
        | column.rlike(r"^\s|\s$")
    )


def missing_required(name: str) -> Column:
    return F.col(name).isNull()


def non_positive(name: str) -> Column:
    return F.col(name).isNull() | (F.col(name) <= 0)


def apply_rules(
    df: DataFrame,
    rules: dict[str, Column],
) -> DataFrame:

    errors = F.array(*[
        F.when(condition, F.lit(reason))
        for reason, condition in rules.items()
    ])

    return df.withColumn(
        "_dq_errors",
        F.filter(errors, lambda error: error.isNotNull()),
    )


def validate_customers(df: DataFrame) -> DataFrame:

    rules = {
        "INVALID_CUSTOMER_ID":
            invalid_identifier("customer_id"),

        "MISSING_CUSTOMER_NAME":
            missing_required("customer_name"),

        "MISSING_CREATED_AT":
            missing_required("created_at"),
    }

    return apply_rules(df, rules)


def validate_products(df: DataFrame) -> DataFrame:

    rules = {
        "INVALID_PRODUCT_ID":
            invalid_identifier("product_id"),

        "MISSING_PRODUCT_NAME":
            missing_required("product_name"),

        "MISSING_CATEGORY":
            missing_required("category"),

        "INVALID_UNIT_PRICE":
            non_positive("unit_price"),

        "MISSING_ACTIVE_FLAG":
            missing_required("active_flag"),
    }

    return apply_rules(df, rules)


def validate_orders(df: DataFrame) -> DataFrame:

    rules = {
        "INVALID_ORDER_ID":
            invalid_identifier("order_id"),

        "INVALID_CUSTOMER_ID":
            invalid_identifier("customer_id"),

        "INVALID_PRODUCT_ID":
            invalid_identifier("product_id"),

        "MISSING_ORDER_DATE":
            missing_required("order_date"),

        "INVALID_QUANTITY":
            non_positive("quantity"),

        "INVALID_UNIT_PRICE":
            non_positive("unit_price"),

        "INVALID_ORDER_STATUS":
            F.col("order_status").isNull()
            | ~F.col("order_status").isin(*VALID_ORDER_STATUSES),

        "INVALID_SOURCE_SEQUENCE":
            F.col("source_sequence").isNull()
            | (F.col("source_sequence") < 0),

        "MISSING_UPDATED_AT":
            missing_required("updated_at"),
    }

    return apply_rules(df, rules)