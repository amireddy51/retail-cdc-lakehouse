# ============================================================
# Step 35.2 — CDC State Transition Tests
#
# Purpose:
# - Validate deterministic event ordering.
# - Verify INSERT, UPDATE and DELETE transitions.
# - Verify stale event protection.
# - Validate soft-delete behavior.
# - Verify final order states.
# ============================================================

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from pyspark.sql.types import StructType

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.cdc_state import (
    evaluate_order_events,
    build_final_order_states,
)


def run_cdc_state_tests(spark):

    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    earlier = timestamp - timedelta(seconds=1)
    later = timestamp + timedelta(seconds=1)

    payload = {
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
    }

    state_schema = StructType([
        field
        for field in SILVER_ORDER_SCHEMA.fields
        if not field.name.startswith("_")
    ])

    def existing_order(order_id, deleted=False):

        business_payload = {
            name: value
            for name, value in payload.items()
            if name != "updated_at"
        }

        return {
            **business_payload,
            "order_id": order_id,
            "source_updated_at": timestamp,
            "is_deleted": deleted,
            "last_event_id": None,
            "last_event_sequence": 100,
            "last_event_timestamp": timestamp,
        }

    current_orders = spark.createDataFrame(
        [
            existing_order("ORD001"),
            existing_order("ORD002", deleted=True),
            existing_order("ORD003"),
            existing_order("ORD004"),
        ],
        state_schema,
    )

    # Format:
    # event_id, order_id, operation, sequence, timestamp,
    # quantity, expected status, expected reason

    scenarios = [
        # Existing active order

        ("E01", "ORD001", "U", 99, later, 5,
         "STALE", "STALE_EVENT"),

        ("E02", "ORD001", "U", 100, earlier, 5,
         "STALE", "STALE_EVENT"),

        ("E03", "ORD001", "U", 100, timestamp, 5,
         "REJECTED", "EVENT_ORDERING_CONFLICT"),

        ("E04", "ORD001", "U", 100, later, 5,
         "APPLIED", None),

        ("E05", "ORD001", "U", 101, earlier, 7,
         "APPLIED", None),

        ("E06", "ORD001", "I", 102, timestamp, 8,
         "REJECTED", "ORDER_ALREADY_EXISTS"),

        ("E07", "ORD001", "D", 103, timestamp, None,
         "APPLIED", None),

        ("E08", "ORD001", "U", 104, timestamp, 10,
         "REJECTED", "UPDATE_AFTER_DELETE"),

        ("E09", "ORD001", "D", 105, timestamp, None,
         "APPLIED", None),

        ("E10", "ORD001", "I", 106, timestamp, 12,
         "REJECTED", "INSERT_AFTER_DELETE"),

        # Previously deleted order

        ("E11", "ORD002", "U", 101, timestamp, 5,
         "REJECTED", "UPDATE_AFTER_DELETE"),

        ("E12", "ORD002", "I", 102, timestamp, 5,
         "REJECTED", "INSERT_AFTER_DELETE"),

        ("E13", "ORD002", "D", 103, timestamp, None,
         "APPLIED", None),

        # New order with multiple events

        ("E14", "ORD005", "U", 1, timestamp, 5,
         "REJECTED", "ORDER_NOT_FOUND"),

        ("E15", "ORD005", "D", 2, timestamp, None,
         "REJECTED", "ORDER_NOT_FOUND"),

        ("E16", "ORD005", "I", 3, timestamp, 4,
         "APPLIED", None),

        ("E17", "ORD005", "I", 4, timestamp, 6,
         "REJECTED", "ORDER_ALREADY_EXISTS"),

        ("E18", "ORD005", "U", 5, timestamp, 9,
         "APPLIED", None),

        ("E19", "ORD005", "D", 6, timestamp, None,
         "APPLIED", None),

        ("E20", "ORD005", "U", 7, timestamp, 15,
         "REJECTED", "UPDATE_AFTER_DELETE"),

        # Unknown order without INSERT

        ("E21", "ORD006", "U", 201, timestamp, 5,
         "REJECTED", "ORDER_NOT_FOUND"),

        ("E22", "ORD006", "D", 202, timestamp, None,
         "REJECTED", "ORDER_NOT_FOUND"),

        # Unchanged business payload with newer sequence

        ("E23", "ORD003", "U", 101, timestamp, 2,
         "APPLIED", None),

        # Order receiving only stale events

        ("E24", "ORD004", "U", 99, timestamp, 20,
         "STALE", "STALE_EVENT"),
    ]

    events = []

    expected = {}

    for (
        event_id,
        order_id,
        operation,
        sequence,
        event_timestamp,
        quantity,
        status,
        reason,
    ) in scenarios:

        event_payload = (
            {name: None for name in payload}
            if operation == "D"
            else {**payload, "quantity": quantity}
        )

        events.append({
            **event_payload,
            "event_id": event_id,
            "order_id": order_id,
            "operation": operation,
            "event_sequence": sequence,
            "event_timestamp": event_timestamp,
        })

        expected[event_id] = (status, reason)

    # Reverse delivery order to validate source ordering.

    incoming = spark.createDataFrame(
        list(reversed(events)),
        ORDER_CDC_SCHEMA,
    )

    evaluated = evaluate_order_events(
        incoming,
        current_orders,
    )

    results = evaluated.select(
        "event_id",
        "_state_status",
        "_state_reason",
    ).collect()

    assert len(results) == len(scenarios)

    assert {
        row["event_id"] for row in results
    } == set(expected)

    for row in sorted(
        results,
        key=lambda row: row["event_id"],
    ):

        actual = (
            row["_state_status"],
            row["_state_reason"],
        )

        assert actual == expected[row["event_id"]], (
            f"{row['event_id']}: "
            f"expected={expected[row['event_id']]}, "
            f"actual={actual}"
        )

        print(
            f"{row['event_id']} — "
            f"{row['_state_status']}: PASS"
        )

    print("CDC STATE TRANSITION TESTS: 24/24 PASS")

    # Validate one final accepted state per affected order.

    final_rows = build_final_order_states(
        evaluated,
        current_orders,
    ).collect()

    expected_states = {
        "ORD001": (7, True, "E09", 105),
        "ORD002": (2, True, "E13", 103),
        "ORD003": (2, False, "E23", 101),
        "ORD005": (9, True, "E19", 6),
    }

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
        assert row["order_date"] == payload["order_date"]

        # Spark may return timezone-naive UTC timestamps.
        assert row["source_updated_at"].replace(
            tzinfo=timezone.utc
        ) == timestamp

        assert row["last_event_timestamp"].replace(
            tzinfo=timezone.utc
        ) == timestamp

        print(f"{row['order_id']} — Final state: PASS")

    print("CDC FINAL STATE TESTS: 4/4 PASS")
    print("CDC STATE PROCESSING TESTS: 28/28 PASS")