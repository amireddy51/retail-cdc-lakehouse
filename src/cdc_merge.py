# ============================================================
# Step 36.4.4 — Recovery-Safe CDC Delta MERGE
#
# Purpose:
# - Apply persisted CDC recovery intent.
# - Verify starting state before modifying Silver.
# - Prevent stale and unexpected state overwrites.
# - Preserve original creation timestamps.
# - Support safe replay after an interrupted execution.
# ============================================================

from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_quality import assert_unique_key


def validate_order_intent(
    orders: DataFrame,
) -> None:

    assert_unique_key(orders, "record_key")

    starting = F.col("starting_order_state")
    final = F.col("final_order_state")

    starting_position = F.struct(
        F.col("starting_order_state.last_event_sequence"),
        F.col("starting_order_state.last_event_timestamp"),
    )

    final_position = F.struct(
        F.col("final_order_state.last_event_sequence"),
        F.col("final_order_state.last_event_timestamp"),
    )

    invalid = (
        final.isNull()
        | ~F.col("final_order_state.order_id").eqNullSafe(
            F.col("record_key")
        )
        | (
            starting.isNotNull()
            & (
                ~F.col(
                    "starting_order_state.order_id"
                ).eqNullSafe(F.col("record_key"))
                | (final_position <= starting_position)
                | ~F.col(
                    "final_order_state._created_at"
                ).eqNullSafe(
                    F.col("starting_order_state._created_at")
                )
            )
        )
    )

    # Enforce required Silver fields before MERGE.

    for field in SILVER_ORDER_SCHEMA.fields:

        if not field.nullable:
            invalid = invalid | F.col(
                f"final_order_state.{field.name}"
            ).isNull()

    if orders.filter(invalid).limit(1).count():
        raise ValueError(
            "Invalid persisted CDC order intent."
        )


def inspect_target_state(
    orders: DataFrame,
    target: DataFrame,
) -> dict:

    columns = SILVER_ORDER_SCHEMA.fieldNames()

    current = target.select(
        F.col("order_id").alias("record_key"),
        F.struct(*columns).alias("_current_state"),
    )

    compared = orders.join(
        current,
        on="record_key",
        how="left",
    )

    matches_start = F.col(
        "_current_state"
    ).eqNullSafe(
        F.col("starting_order_state")
    )

    matches_final = F.col(
        "_current_state"
    ).eqNullSafe(
        F.col("final_order_state")
    )

    return compared.agg(
        F.count("*").alias("planned_count"),

        F.count(
            F.when(matches_final, 1)
        ).alias("already_applied_count"),

        F.count(
            F.when(
                ~matches_final & matches_start,
                1,
            )
        ).alias("pending_count"),

        F.count(
            F.when(
                ~matches_final & ~matches_start,
                1,
            )
        ).alias("conflict_count"),

    ).first().asDict()


def merge_cdc_orders(
    spark: SparkSession,
    intent_table: str,
    target_table: str,
    batch_id: str,
) -> dict:

    intent = spark.table(intent_table).filter(
        F.col("batch_id") == batch_id
    )

    # Require a valid lifecycle state before business writes.

    headers = (
        intent.filter(F.col("record_type") == "HEADER")
        .select("status")
        .limit(2)
        .collect()
    )

    if len(headers) != 1:
        raise RuntimeError(
            "Expected exactly one CDC recovery header."
        )

    if headers[0]["status"] != "APPLYING":
        raise RuntimeError(
            "CDC batch must be in APPLYING status."
        )

    orders = intent.filter(
        F.col("record_type") == "ORDER"
    ).select(
        "record_key",
        "starting_order_state",
        "final_order_state",
    )

    validate_order_intent(orders)

    target = spark.table(target_table)

    assert_unique_key(target, "order_id")

    # Verify current target against persisted recovery intent.

    before = inspect_target_state(
        orders,
        target,
    )

    if before["conflict_count"] > 0:
        raise RuntimeError(
            "Unexpected Silver target state detected. "
            "CDC MERGE blocked."
        )

    columns = SILVER_ORDER_SCHEMA.fieldNames()

    if before["pending_count"] > 0:

        starting_match = " AND ".join(
            f"(target.`{name}` <=> "
            f"source.starting_order_state.`{name}`)"
            for name in columns
        )

        final_match = " AND ".join(
            f"(target.`{name}` <=> "
            f"source.final_order_state.`{name}`)"
            for name in columns
        )

        update_assignments = ", ".join(
            f"target.`{name}` = "
            f"source.final_order_state.`{name}`"
            for name in columns
            if name not in {
                "order_id",
                "_created_at",
            }
        )

        insert_columns = ", ".join(
            f"`{name}`"
            for name in columns
        )

        insert_values = ", ".join(
            f"source.final_order_state.`{name}`"
            for name in columns
        )

        view_name = f"_cdc_merge_{uuid4().hex}"

        orders.createOrReplaceTempView(view_name)

        try:

            spark.sql(f"""
                MERGE INTO {target_table} AS target

                USING {view_name} AS source

                ON target.order_id = source.record_key

                WHEN MATCHED
                    AND source.starting_order_state IS NOT NULL
                    AND ({starting_match})
                    AND NOT ({final_match})

                THEN UPDATE SET
                    {update_assignments}

                WHEN NOT MATCHED
                    AND source.starting_order_state IS NULL

                THEN INSERT (
                    {insert_columns}
                )
                VALUES (
                    {insert_values}
                )
            """)

        finally:
            spark.catalog.dropTempView(view_name)

    # Verify committed business state after MERGE or replay.

    after = inspect_target_state(
        orders,
        spark.table(target_table),
    )

    if (
        after["planned_count"] != before["planned_count"]
        or after["pending_count"] != 0
        or after["conflict_count"] != 0
        or after["already_applied_count"]
        != before["planned_count"]
    ):
        raise RuntimeError(
            f"Post-MERGE reconciliation failed: {after}"
        )

    return {
        "planned_orders": before["planned_count"],
        "already_applied_before_merge":
            before["already_applied_count"],
        "orders_requiring_merge":
            before["pending_count"],
        "verified_orders":
            after["already_applied_count"],
    }