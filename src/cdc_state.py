# ============================================================
# Step 35.1 — CDC State Processing
#
# Purpose:
# - Evaluate CDC events in deterministic source order.
# - Protect existing state against stale events.
# - Enforce INSERT, UPDATE and DELETE business rules.
# - Preserve soft-deleted orders.
# - Derive one final accepted state per affected order.
# ============================================================

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.cdc_deduplication import PAYLOAD_COLUMNS
from src.silver_schemas import SILVER_ORDER_SCHEMA


def evaluate_order_events(
    events: DataFrame,
    current_orders: DataFrame,
) -> DataFrame:

    baseline = current_orders.select(
        "order_id",
        F.col("last_event_sequence").alias("_prior_sequence"),
        F.col("last_event_timestamp").alias("_prior_timestamp"),
        F.col("is_deleted").alias("_prior_deleted"),
    )

    order_window = Window.partitionBy("order_id")

    evaluated = (
        events.join(
            baseline,
            on="order_id",
            how="left",
        )
        .withColumn(
            "_position",
            F.struct(
                F.col("event_sequence").alias("sequence"),
                F.col("event_timestamp").alias("timestamp"),
            ),
        )
        .withColumn(
            "_baseline_position",
            F.struct(
                F.col("_prior_sequence").alias("sequence"),
                F.col("_prior_timestamp").alias("timestamp"),
            ),
        )
        .withColumn(
            "_prior_exists",
            F.col("_prior_sequence").isNotNull(),
        )
    )

    # Identify the first valid INSERT for an unknown order.

    evaluated = evaluated.withColumn(
        "_first_insert",
        F.min(
            F.when(
                ~F.col("_prior_exists")
                & (F.col("operation") == "I"),
                F.col("_position"),
            )
        ).over(order_window),
    )

    # Determine whether an order exists at an event position.

    evaluated = evaluated.withColumn(
        "_order_exists",
        F.col("_prior_exists")
        | (
            F.col("_first_insert").isNotNull()
            & (
                F.col("_position")
                >= F.col("_first_insert")
            )
        ),
    )

    # Identify the first eligible DELETE.

    evaluated = evaluated.withColumn(
        "_first_delete",
        F.min(
            F.when(
                (F.col("operation") == "D")
                & F.col("_order_exists")
                & (
                    ~F.col("_prior_exists")
                    | (
                        F.col("_position")
                        > F.col("_baseline_position")
                    )
                ),
                F.col("_position"),
            )
        ).over(order_window),
    )

    previously_deleted = (
        F.coalesce(
            F.col("_prior_deleted"),
            F.lit(False),
        )
        | (
            F.col("_first_delete").isNotNull()
            & (
                F.col("_position")
                > F.col("_first_delete")
            )
        )
    )

    stale_event = (
        F.col("_prior_exists")
        & (
            F.col("_position")
            < F.col("_baseline_position")
        )
    )

    same_ordering = (
        F.col("_prior_exists")
        & (
            F.col("_position")
            == F.col("_baseline_position")
        )
    )

    operation = F.col("operation")

    # Apply the CDC decision matrix.

    reason = (
        F.when(
            operation.isNull()
            | ~operation.isin("I", "U", "D"),
            F.lit("INVALID_OPERATION"),
        )
        .when(
            stale_event,
            F.lit("STALE_EVENT"),
        )
        .when(
            same_ordering,
            F.lit("EVENT_ORDERING_CONFLICT"),
        )
        .when(
            (operation == "I") & previously_deleted,
            F.lit("INSERT_AFTER_DELETE"),
        )
        .when(
            (operation == "I")
            & (
                F.col("_prior_exists")
                | (
                    F.col("_position")
                    != F.col("_first_insert")
                )
            ),
            F.lit("ORDER_ALREADY_EXISTS"),
        )
        .when(
            operation.isin("U", "D")
            & ~F.col("_order_exists"),
            F.lit("ORDER_NOT_FOUND"),
        )
        .when(
            (operation == "U") & previously_deleted,
            F.lit("UPDATE_AFTER_DELETE"),
        )
    )

    return (
        evaluated.withColumn(
            "_state_reason",
            reason,
        )
        .withColumn(
            "_state_status",
            F.when(
                F.col("_state_reason") == "STALE_EVENT",
                F.lit("STALE"),
            )
            .when(
                F.col("_state_reason").isNotNull(),
                F.lit("REJECTED"),
            )
            .otherwise(F.lit("APPLIED")),
        )
        .drop(
            "_prior_sequence",
            "_prior_timestamp",
            "_prior_deleted",
            "_position",
            "_baseline_position",
            "_prior_exists",
            "_first_insert",
            "_order_exists",
            "_first_delete",
        )
    )


def build_final_order_states(
    evaluated_events: DataFrame,
    current_orders: DataFrame,
) -> DataFrame:

    applied = evaluated_events.filter(
        F.col("_state_status") == "APPLIED"
    )

    # Retain the latest accepted event and business payload.

    final_events = (
        applied.groupBy("order_id")
        .agg(
            F.max(
                F.struct(
                    "event_sequence",
                    "event_timestamp",
                    "event_id",
                    "operation",
                )
            ).alias("_last_event"),

            F.max(
                F.when(
                    F.col("operation").isin("I", "U"),
                    F.struct(
                        "event_sequence",
                        "event_timestamp",
                        *PAYLOAD_COLUMNS,
                    ),
                )
            ).alias("_last_payload"),
        )
    )

    # Existing business values are required for DELETE events.

    prior_payload = current_orders.select(
        "order_id",
        *[
            F.col(
                "source_updated_at"
                if name == "updated_at"
                else name
            ).alias(f"_prior_{name}")
            for name in PAYLOAD_COLUMNS
        ],
    )

    combined = final_events.join(
        prior_payload,
        on="order_id",
        how="left",
    )

    business_payload = [
        F.when(
            F.col("_last_payload").isNotNull(),
            F.col(f"_last_payload.{name}"),
        )
        .otherwise(F.col(f"_prior_{name}"))
        .alias(
            "source_updated_at"
            if name == "updated_at"
            else name
        )
        for name in PAYLOAD_COLUMNS
    ]

    business_columns = [
        name
        for name in SILVER_ORDER_SCHEMA.fieldNames()
        if not name.startswith("_")
    ]

    return (
        combined.select(
            "order_id",
            *business_payload,
            (
                F.col("_last_event.operation") == "D"
            ).alias("is_deleted"),
            F.col("_last_event.event_id")
            .alias("last_event_id"),
            F.col("_last_event.event_sequence")
            .alias("last_event_sequence"),
            F.col("_last_event.event_timestamp")
            .alias("last_event_timestamp"),
        )
        .select(*business_columns)
    )