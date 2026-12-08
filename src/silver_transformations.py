# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 13 — Customer and Product Silver Transformations
#
# Purpose:
# - Apply business data-quality rules.
# - Identify duplicate business keys.
# - Separate accepted and rejected records.
# - Prepare validated records for Silver Delta MERGE.
# ============================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.silver_schemas import (
    SILVER_CUSTOMER_SCHEMA,
    SILVER_PRODUCT_SCHEMA,
)

from src.silver_validation import (
    validate_customers,
    validate_products,
)

from src.silver_quality import validate_duplicate_keys


def split_records(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Separate accepted and rejected records."""

    accepted = df.filter(F.size("_dq_errors") == 0)
    rejected = df.filter(F.size("_dq_errors") > 0)

    return accepted, rejected


def prepare_silver_records(
    df: DataFrame,
    schema,
) -> DataFrame:
    """Prepare accepted records using the target schema."""

    business_columns = [
        name
        for name in schema.fieldNames()
        if not name.startswith("_")
    ]

    payload = F.to_json(
        F.struct(*[
            F.col(name) for name in business_columns
        ]),
        options={
            "ignoreNullFields": "false",
            "timeZone": "UTC",
            "timestampFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
        },
    )

    return (
        df.select(*business_columns)
        .withColumn("_record_hash", F.sha2(payload, 256))
        .withColumn("_created_at", F.current_timestamp())
        .withColumn("_updated_at", F.current_timestamp())
        .select(*schema.fieldNames())
    )


def transform_customers(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Validate and prepare customer records."""

    validated = validate_customers(df)

    validated = validate_duplicate_keys(
        validated,
        "customer_id",
    )

    accepted, rejected = split_records(validated)

    return (
        prepare_silver_records(
            accepted,
            SILVER_CUSTOMER_SCHEMA,
        ),
        rejected,
    )


def transform_products(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Validate and prepare product records."""

    validated = validate_products(df)

    validated = validate_duplicate_keys(
        validated,
        "product_id",
    )

    accepted, rejected = split_records(validated)

    return (
        prepare_silver_records(
            accepted,
            SILVER_PRODUCT_SCHEMA,
        ),
        rejected,
    )
 # ============================================================
# Phase 3 — Silver Layer Implementation
# Step 17 — Initial Order Transformation
#
# Purpose:
# - Validate initial order business rules.
# - Identify duplicate order identifiers.
# - Validate customer and product references.
# - Initialize CDC ordering metadata.
# - Prepare accepted records for Silver processing.
# ============================================================

from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_validation import validate_orders
from src.silver_quality import validate_order_references


def transform_initial_orders(
    orders: DataFrame,
    customers: DataFrame,
    products: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Validate and prepare initial order records."""

    validated = validate_orders(orders)

    validated = validate_duplicate_keys(
        validated,
        "order_id",
    )

    validated = validate_order_references(
        validated,
        customers,
        products,
    )

    accepted, rejected = split_records(validated)

    prepared = (
        accepted
        .withColumnRenamed(
            "updated_at",
            "source_updated_at",
        )
        .withColumn("is_deleted", F.lit(False))
        .withColumn(
            "last_event_id",
            F.lit(None).cast("string"),
        )
        .withColumn(
            "last_event_sequence",
            F.col("source_sequence"),
        )
        .withColumn(
            "last_event_timestamp",
            F.col("source_updated_at"),
        )
    )

    return (
        prepare_silver_records(
            prepared,
            SILVER_ORDER_SCHEMA,
        ),
        rejected,
    )