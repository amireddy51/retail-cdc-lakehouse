# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 15 — Customer and Product Incremental Delta MERGE
#
# Purpose:
# - Insert new customer and product records.
# - Update existing records only when business data changes.
# - Preserve original creation timestamps.
# - Prevent duplicate records during replay.
# - Validate source and target business-key uniqueness.
# ============================================================

from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession

from src.silver_quality import assert_unique_key


def merge_dimension(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    key: str,
) -> None:
    """Apply replay-safe Type 1 dimension updates."""

    target_df = spark.table(target_table)

    source_schema = [
        (field.name, field.dataType.simpleString())
        for field in source_df.schema.fields
    ]

    target_schema = [
        (field.name, field.dataType.simpleString())
        for field in target_df.schema.fields
    ]

    if source_schema != target_schema:
        raise ValueError(
            f"Source and target schema mismatch: {target_table}"
        )

    assert_unique_key(source_df, key)
    assert_unique_key(target_df, key)

    columns = target_df.columns

    update_columns = [
        name
        for name in columns
        if name not in {key, "_created_at", "_updated_at"}
    ]

    update_assignments = [
        f"target.`{name}` = source.`{name}`"
        for name in update_columns
    ]

    update_assignments.append(
        "target.`_updated_at` = current_timestamp()"
    )

    insert_columns = ", ".join(
        f"`{name}`" for name in columns
    )

    insert_values = ", ".join(
        f"source.`{name}`" for name in columns
    )

    view_name = f"_silver_merge_{uuid4().hex}"

    source_df.createOrReplaceTempView(view_name)

    try:
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING {view_name} AS source
            ON target.`{key}` = source.`{key}`

            WHEN MATCHED
                AND NOT (
                    target._record_hash
                    <=> source._record_hash
                )
            THEN UPDATE SET
                {', '.join(update_assignments)}

            WHEN NOT MATCHED THEN INSERT (
                {insert_columns}
            )
            VALUES (
                {insert_values}
            )
        """)

        assert_unique_key(
            spark.table(target_table),
            key,
        )

    finally:
        spark.catalog.dropTempView(view_name)

# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 19 — Replay-Safe Initial Order Persistence
#
# Purpose:
# - Insert validated initial orders into Silver.
# - Prevent duplicate orders during replay.
# - Protect existing orders from initial-load overwrites.
# - Preserve CDC-managed state and technical timestamps.
# ============================================================


def merge_initial_orders(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
) -> None:
    """Insert initial orders without overwriting existing state."""

    target_df = spark.table(target_table)

    source_schema = [
        (field.name, field.dataType.simpleString())
        for field in source_df.schema.fields
    ]

    target_schema = [
        (field.name, field.dataType.simpleString())
        for field in target_df.schema.fields
    ]

    if source_schema != target_schema:
        raise ValueError(
            f"Source and target schema mismatch: {target_table}"
        )

    assert_unique_key(source_df, "order_id")
    assert_unique_key(target_df, "order_id")

    columns = target_df.columns

    insert_columns = ", ".join(
        f"`{name}`" for name in columns
    )

    insert_values = ", ".join(
        f"source.`{name}`" for name in columns
    )

    view_name = f"_initial_orders_{uuid4().hex}"

    source_df.createOrReplaceTempView(view_name)

    try:
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING {view_name} AS source
            ON target.order_id = source.order_id

            WHEN NOT MATCHED THEN INSERT (
                {insert_columns}
            )
            VALUES (
                {insert_values}
            )
        """)

        assert_unique_key(
            spark.table(target_table),
            "order_id",
        )

    finally:
        spark.catalog.dropTempView(view_name)