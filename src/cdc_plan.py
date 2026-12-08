# ============================================================
# Step 36.3 — Integrated CDC Processing Plan
#
# Purpose:
# - Combine existing CDC validation and processing modules.
# - Determine the outcome of every incoming event occurrence.
# - Derive final accepted order states.
# - Prevent invalid, duplicate and stale events from applying.
# - Prepare results for durable recovery intent.
# ============================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.cdc_validation import validate_cdc_events
from src.cdc_deduplication import (
    ORDERING_COLUMNS,
    add_event_hash,
    compare_with_event_ledger,
    classify_batch_events,
)
from src.silver_quality import (
    assert_unique_key,
    validate_order_references,
)
from src.cdc_state import (
    evaluate_order_events,
    build_final_order_states,
)


def check_rejected_conflict_history(
    events: DataFrame,
    rejected_records: DataFrame,
) -> DataFrame:

    # Preserve evidence of previously quarantined conflicts,
    # including conflicts without a canonical ledger entry.

    conflict_history = (
        rejected_records.filter(
            (F.col("dataset") == "orders_cdc")
            & F.col("reason_code").isin(
                "EVENT_ID_CONFLICT",
                "EVENT_ORDERING_CONFLICT",
                "RELATED_EVENT_CONFLICT",
            )
        )
        .select(
            F.from_json(
                "record_payload",
                ORDER_CDC_SCHEMA,
                options={
                    "timeZone": "UTC",
                    "timestampFormat":
                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
                },
            ).alias("_event")
        )
        .select("_event.*")
    )

    blocked_identities = (
        conflict_history.select("event_id")
        .filter(F.col("event_id").isNotNull())
        .distinct()
        .withColumn("_blocked_identity", F.lit(True))
    )

    blocked_positions = (
        conflict_history.select(*ORDERING_COLUMNS)
        .filter(
            F.col("order_id").isNotNull()
            & F.col("event_sequence").isNotNull()
            & F.col("event_timestamp").isNotNull()
        )
        .distinct()
        .withColumn("_blocked_position", F.lit(True))
    )

    return (
        events.join(
            blocked_identities,
            on="event_id",
            how="left",
        )
        .join(
            blocked_positions,
            on=ORDERING_COLUMNS,
            how="left",
        )
        .withColumn(
            "_dq_errors",
            F.array_union(
                F.col("_dq_errors"),
                F.filter(
                    F.array(
                        F.when(
                            F.col("_blocked_identity"),
                            F.lit("EVENT_ID_CONFLICT"),
                        ),
                        F.when(
                            F.col("_blocked_position"),
                            F.lit("EVENT_ORDERING_CONFLICT"),
                        ),
                    ),
                    lambda error: error.isNotNull(),
                ),
            ),
        )
        .drop("_blocked_identity", "_blocked_position")
    )


def build_cdc_plan(
    events: DataFrame,
    current_orders: DataFrame,
    customers: DataFrame,
    products: DataFrame,
    ledger: DataFrame,
    rejected_records: DataFrame,
) -> tuple[DataFrame, DataFrame]:

    # Protect logical keys before joining.

    assert_unique_key(current_orders, "order_id")
    assert_unique_key(ledger, "event_id")

    # Record-level validation and deterministic event identity.

    prepared = add_event_hash(
        validate_cdc_events(events)
    )

    # Reference validation applies only to INSERT and UPDATE.

    requires_payload = F.coalesce(
        F.col("operation").isin("I", "U"),
        F.lit(False),
    )

    prepared = validate_order_references(
        prepared.filter(requires_payload),
        customers,
        products,
    ).unionByName(
        prepared.filter(~requires_payload)
    )

    # Compare incoming events against persisted history.

    prepared = compare_with_event_ledger(
        prepared,
        ledger,
    )

    prepared = check_rejected_conflict_history(
        prepared,
        rejected_records,
    )

    # Identify within-batch conflicts and duplicates.

    classified = classify_batch_events(prepared)

    # Only new, valid and unique events enter state processing.

    candidates = classified.filter(
        (F.size("_dq_errors") == 0)
        & (F.col("_historical_status") == "NEW")
        & (F.col("_duplicate_status") == "UNIQUE")
    )

    evaluated = evaluate_order_events(
        candidates,
        current_orders,
    )

    final_states = build_final_order_states(
        evaluated,
        current_orders,
    )

    state_results = evaluated.select(
        "event_id",
        "_event_hash",
        "_duplicate_status",
        "_state_status",
        "_state_reason",
    )

    outcomes = classified.join(
        state_results,
        on=[
            "event_id",
            "_event_hash",
            "_duplicate_status",
        ],
        how="left",
    )
    exact_replay = (
        F.col("_historical_status") == "EXACT_REPLAY"
    )

    # Preserve previously recorded terminal outcomes.
    # Exact historical replays must not reapply business changes.

    outcomes = outcomes.withColumn(
        "_dq_errors",
        F.when(
            exact_replay,
            F.array().cast("array<string>"),
        )
        .when(
            F.col("_state_status") == "REJECTED",
            F.array_union(
                F.col("_dq_errors"),
                F.array(F.col("_state_reason")),
            ),
        )
        .otherwise(F.col("_dq_errors")),
    )

    # Assign one processing outcome to each input occurrence.

    outcomes = outcomes.withColumn(
        "_outcome_status",
        F.when(exact_replay, F.lit("DUPLICATE"))
        .when(
            F.size("_dq_errors") > 0,
            F.lit("REJECTED"),
        )
        .when(
            F.col("_historical_status") == "EQUIVALENT_REPLAY",
            F.lit("DUPLICATE"),
        )
        .when(
            F.col("_duplicate_status").isin(
                "EXACT_DUPLICATE",
                "EQUIVALENT_DUPLICATE",
            ),
            F.lit("DUPLICATE"),
        )
        .otherwise(F.col("_state_status")),
    )

    outcomes = outcomes.withColumn(
        "_outcome_reason",
        F.when(
            exact_replay,
            F.lit("EXACT_REPLAY"),
        )
        .when(
            F.col("_outcome_status") == "REJECTED",
            F.array_min("_dq_errors"),
        )
        .when(
            F.col("_historical_status") == "EQUIVALENT_REPLAY",
            F.lit("EQUIVALENT_REPLAY"),
        )
        .when(
            F.col("_outcome_status") == "DUPLICATE",
            F.col("_duplicate_status"),
        )
        .otherwise(F.col("_state_reason")),
    )

    return outcomes, final_states