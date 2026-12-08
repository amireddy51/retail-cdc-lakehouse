# ============================================================
# Step 36.3.1 — Integrated CDC Processing Plan Tests
#
# Purpose:
# - Validate the complete CDC classification flow.
# - Verify historical replay and conflict handling.
# - Verify reference validation and state transitions.
# - Reconcile event outcomes and final order states.
# ============================================================

from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.cdc_deduplication import add_event_hash
from src.cdc_plan import build_cdc_plan


def run_cdc_plan_tests(spark):

    timestamp = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    payload = {
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
    }

    event_schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("_source_file", StringType(), False),
        StructField("_case", StringType(), False),
    ])

    state_schema = StructType([
        field
        for field in SILVER_ORDER_SCHEMA.fields
        if not field.name.startswith("_")
    ])

    def make_event(
        case,
        event_id,
        order_id,
        operation,
        sequence,
        quantity,
    ):

        values = (
            {name: None for name in payload}
            if operation == "D"
            else {**payload, "quantity": quantity}
        )

        if case in (
            "invalid_reference",
            "rejected_replay",
            "ledger_rejected",
        ):
            values["customer_id"] = "UNKNOWN_CUSTOMER"

        return {
            **values,
            "_case": case,
            "event_id": event_id,
            "order_id": order_id,
            "operation": operation,
            "event_sequence": sequence,
            "event_timestamp": timestamp,
            "_source_file": (
                "cdc_002.csv"
                if case.endswith("_duplicate")
                else "cdc_001.csv"
            ),
        }

    def make_order(order_id, sequence, event_id=None):

        return {
            **{
                name: value
                for name, value in payload.items()
                if name != "updated_at"
            },
            "order_id": order_id,
            "source_updated_at": timestamp,
            "is_deleted": False,
            "last_event_id": event_id,
            "last_event_sequence": sequence,
            "last_event_timestamp": timestamp,
        }

    # --------------------------------------------------------
    # Existing Silver state and reference datasets
    # --------------------------------------------------------

    current_orders = spark.createDataFrame(
        [
            make_order("ORD001", 100),
            make_order("ORD002", 108, "L05"),
        ],
        state_schema,
    )

    customers = spark.createDataFrame(
        [("C001",)],
        "customer_id string",
    )

    products = spark.createDataFrame(
        [("P001",)],
        "product_id string",
    )

    # --------------------------------------------------------
    # Historical event ledger
    # --------------------------------------------------------

    ledger_events = [
        ("ledger_applied", "L01", "ORD002", "U", 105, 3),
        ("ledger_applied", "L02", "ORD002", "U", 106, 4),
        ("ledger_applied", "L05", "ORD002", "U", 108, 2),
        ("ledger_rejected", "L06", "ORD002", "U", 109, 5),
    ]

    ledger = add_event_hash(
        spark.createDataFrame(
            [
                make_event(*event)
                for event in ledger_events
            ],
            event_schema,
        )
    ).select(
        "event_id",
        "order_id",
        "event_sequence",
        "event_timestamp",
        F.col("_event_hash").alias("event_hash"),
        F.when(
            F.col("_case") == "ledger_rejected",
            F.lit("REJECTED"),
        )
        .otherwise(F.lit("APPLIED"))
        .alias("status"),
    )

    # --------------------------------------------------------
    # Historical quarantined conflict
    # --------------------------------------------------------

    rejected_records = spark.createDataFrame(
        [
            make_event(
                "history",
                "Q01",
                "ORD009",
                "I",
                200,
                5,
            )
        ],
        event_schema,
    ).select(
        F.lit("orders_cdc").alias("dataset"),
        F.lit("EVENT_ID_CONFLICT").alias("reason_code"),
        F.to_json(
            F.struct(*ORDER_CDC_SCHEMA.fieldNames()),
            options={
                "ignoreNullFields": "false",
                "timeZone": "UTC",
                "timestampFormat":
                    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
            },
        ).alias("record_payload"),
    )

    # --------------------------------------------------------
    # Incoming CDC scenarios
    #
    # Format:
    # case, event_id, order_id, operation, sequence, quantity,
    # expected status, expected reason
    # --------------------------------------------------------

    scenarios = [

        ("update", "E01", "ORD001", "U", 101, 5,
         "APPLIED", None),

        ("update_duplicate", "E01", "ORD001", "U", 101, 5,
         "DUPLICATE", "EXACT_DUPLICATE"),

        ("equivalent_update", "E02", "ORD001", "U", 101, 5,
         "DUPLICATE", "EQUIVALENT_DUPLICATE"),

        ("stale", "E03", "ORD001", "U", 99, 8,
         "STALE", "STALE_EVENT"),

        ("delete", "E04", "ORD001", "D", 102, None,
         "APPLIED", None),

        ("post_delete_update", "E05", "ORD001", "U", 103, 9,
         "REJECTED", "UPDATE_AFTER_DELETE"),

        ("post_delete_duplicate", "E05", "ORD001", "U", 103, 9,
         "DUPLICATE", "EXACT_DUPLICATE"),

        ("insert", "E06", "ORD003", "I", 1, 4,
         "APPLIED", None),

        ("invalid_reference", "E07", "ORD003", "U", 2, 12,
         "REJECTED", "CUSTOMER_NOT_FOUND"),

        ("new_update", "E08", "ORD003", "U", 3, 8,
         "APPLIED", None),

        ("unknown_update", "E09", "ORD004", "U", 1, 5,
         "REJECTED", "ORDER_NOT_FOUND"),

        ("historical_replay", "L01", "ORD002", "U", 105, 3,
         "DUPLICATE", "EXACT_REPLAY"),

        ("historical_equivalent", "L03", "ORD002", "U", 105, 3,
         "DUPLICATE", "EQUIVALENT_REPLAY"),

        ("canonical_replay", "L02", "ORD002", "U", 106, 4,
         "DUPLICATE", "EXACT_REPLAY"),

        ("identity_conflict", "L02", "ORD002", "U", 107, 9,
         "REJECTED", "EVENT_ID_CONFLICT"),

        ("historical_ordering_conflict",
         "L04", "ORD002", "U", 108, 7,
         "REJECTED", "EVENT_ORDERING_CONFLICT"),

        ("blocked_position", "Q02", "ORD009", "I", 200, 5,
         "REJECTED", "EVENT_ORDERING_CONFLICT"),

        ("blocked_identity", "Q01", "ORD009", "I", 201, 5,
         "REJECTED", "EVENT_ID_CONFLICT"),

        ("same_baseline", "E10", "ORD001", "U", 100, 9,
         "REJECTED", "EVENT_ORDERING_CONFLICT"),

        ("rejected_replay", "L06", "ORD002", "U", 109, 5,
         "DUPLICATE", "EXACT_REPLAY"),
    ]

    incoming = spark.createDataFrame(
        [
            make_event(*scenario[:6])
            for scenario in reversed(scenarios)
        ],
        event_schema,
    )

    expected = {
        scenario[0]: scenario[6:]
        for scenario in scenarios
    }

    # --------------------------------------------------------
    # Execute the integrated CDC processing plan
    # --------------------------------------------------------

    outcomes, final_states = build_cdc_plan(
        events=incoming,
        current_orders=current_orders,
        customers=customers,
        products=products,
        ledger=ledger,
        rejected_records=rejected_records,
    )

    results = outcomes.select(
        "_case",
        "_outcome_status",
        "_outcome_reason",
    ).collect()

    assert len(results) == len(scenarios)

    assert {
        row["_case"] for row in results
    } == set(expected)

    for row in sorted(
        results,
        key=lambda row: row["_case"],
    ):

        actual = (
            row["_outcome_status"],
            row["_outcome_reason"],
        )

        assert actual == expected[row["_case"]], (
            f"{row['_case']}: "
            f"expected={expected[row['_case']]}, "
            f"actual={actual}"
        )

        print(f"{row['_case']}: PASS")

    print("CDC EVENT OUTCOME TESTS: 20/20 PASS")

    # --------------------------------------------------------
    # Final state reconciliation
    # --------------------------------------------------------

    expected_states = {
        "ORD001": (5, True, "E04", 102),
        "ORD003": (8, False, "E08", 3),
    }

    final_rows = final_states.collect()

    assert len(final_rows) == len(expected_states)

    assert {
        row["order_id"] for row in final_rows
    } == set(expected_states)

    for row in sorted(
        final_rows,
        key=lambda row: row["order_id"],
    ):

        actual = (
            row["quantity"],
            row["is_deleted"],
            row["last_event_id"],
            row["last_event_sequence"],
        )

        assert actual == expected_states[row["order_id"]]

        assert row["customer_id"] == "C001"
        assert row["product_id"] == "P001"
        assert row["unit_price"] == Decimal("100.00")
        assert row["order_status"] == "COMPLETED"

        print(f"{row['order_id']} — Final state: PASS")

    print("CDC FINAL STATE TESTS: 2/2 PASS")

    # --------------------------------------------------------
    # Event occurrence reconciliation
    # --------------------------------------------------------

    counts = {
        status: sum(
            row["_outcome_status"] == status
            for row in results
        )
        for status in (
            "APPLIED",
            "REJECTED",
            "DUPLICATE",
            "STALE",
        )
    }

    assert counts == {
        "APPLIED": 4,
        "REJECTED": 8,
        "DUPLICATE": 7,
        "STALE": 1,
    }

    assert sum(counts.values()) == len(scenarios)

    print(f"Outcome counts: {counts}")
    print("CDC INPUT RECONCILIATION: PASS")
    print("INTEGRATED CDC PLAN TESTS: 23/23 PASS")