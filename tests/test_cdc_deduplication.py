# ============================================================
# Step 34.4 — CDC Deduplication and Conflict Tests
# Purpose: Validate event hashing, duplicates and conflicts.
# ============================================================

from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.cdc_validation import validate_cdc_events
from src.cdc_deduplication import (
    add_event_hash,
    detect_conflicts,
    classify_duplicates,
)


def run_cdc_deduplication_tests(spark):
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    base_event = {
        "event_id": "EVT001",
        "operation": "I",
        "event_sequence": 2001,
        "event_timestamp": timestamp,
        "order_id": "ORD001",
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
        "_source_file": "cdc_001.csv",
    }

    schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("_source_file", StringType(), False),
    ])

    def prepare(overrides):
        rows = [
            {**base_event, **values}
            for values in overrides
        ]

        return add_event_hash(
            validate_cdc_events(
                spark.createDataFrame(rows, schema)
            )
        )

    # Test 1 — Exact duplicate

    df = prepare([
        {},
        {"_source_file": "cdc_002.csv"},
    ])

    results = classify_duplicates(df).collect()

    assert len({row["_event_hash"] for row in results}) == 1

    assert sorted(
        row["_duplicate_status"] for row in results
    ) == ["EXACT_DUPLICATE", "UNIQUE"]

    print("Test 1 — Exact duplicate: PASS")

    # Test 2 — Equivalent events

    df = prepare([
        {},
        {"event_id": "EVT002"},
    ])

    results = classify_duplicates(df).collect()

    assert len({row["_event_hash"] for row in results}) == 1

    assert sorted(
        row["_duplicate_status"] for row in results
    ) == ["EQUIVALENT_DUPLICATE", "UNIQUE"]

    print("Test 2 — Equivalent duplicate: PASS")

    # Test 3 — Conflicting event identity

    df = prepare([
        {},
        {"quantity": 5, "event_sequence": 2002},
    ])

    results = detect_conflicts(df).collect()

    assert all(
        set(row["_dq_errors"]) == {"EVENT_ID_CONFLICT"}
        for row in results
    )

    print("Test 3 — Event identity conflict: PASS")

    # Test 4 — Conflicting ordering position

    df = prepare([
        {},
        {"event_id": "EVT002", "quantity": 5},
    ])

    results = detect_conflicts(df).collect()

    assert all(
        set(row["_dq_errors"]) == {
            "EVENT_ORDERING_CONFLICT"
        }
        for row in results
    )

    print("Test 4 — Event ordering conflict: PASS")

    # Test 5 — Independent events

    df = prepare([
        {},
        {
            "event_id": "EVT002",
            "event_sequence": 2002,
        },
    ])

    results = classify_duplicates(
        detect_conflicts(df)
    ).collect()

    assert all(
        not row["_dq_errors"]
        and row["_duplicate_status"] == "UNIQUE"
        for row in results
    )

    print("Test 5 — Independent events: PASS")

    # Test 6 — DELETE payload normalization

    df = prepare([
        {"operation": "D"},
        {
            "operation": "D",
            "customer_id": None,
            "product_id": None,
            "order_date": None,
            "quantity": None,
            "unit_price": None,
            "order_status": None,
            "updated_at": None,
        },
    ])

    results = df.collect()

    assert all(not row["_dq_errors"] for row in results)

    assert len({
        row["_event_hash"] for row in results
    }) == 1

    print("Test 6 — DELETE normalization: PASS")

    # Test 7 — Conflicting identity and ordering

    df = prepare([
        {},
        {"quantity": 5},
    ])

    results = detect_conflicts(df).collect()

    assert all(
        set(row["_dq_errors"]) == {
            "EVENT_ID_CONFLICT",
            "EVENT_ORDERING_CONFLICT",
        }
        for row in results
    )

    print("Test 7 — Combined conflicts: PASS")

    # Test 8 — Deterministic representative selection

    df = prepare([
        {"event_id": "EVT002"},
        {"event_id": "EVT001"},
    ])

    results = classify_duplicates(df).filter(
        F.col("_duplicate_status") == "UNIQUE"
    ).collect()

    assert len(results) == 1
    assert results[0]["event_id"] == "EVT001"

    print("Test 8 — Representative selection: PASS")

    print("CDC DEDUPLICATION TESTS: 8/8 PASS")

# ============================================================
# Step 34.6 — Historical CDC Conflict Tests
# Purpose: Validate cross-batch replay and conflict detection.
# ============================================================

def run_historical_cdc_tests(spark):
    from src.cdc_deduplication import compare_with_event_ledger

    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    base_event = {
        "event_id": "EVT001",
        "operation": "I",
        "event_sequence": 2001,
        "event_timestamp": timestamp,
        "order_id": "ORD001",
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
    }

    schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("_case", StringType(), False),
    ])

    def prepare(records):
        return add_event_hash(
            validate_cdc_events(
                spark.createDataFrame(
                    [{**base_event, **row} for row in records],
                    schema,
                )
            )
        )

    # Prepare synthetic historical ledger

    ledger = prepare([
        {
            "_case": "APPLIED",
        },
        {
            "_case": "REJECTED",
            "event_id": "EVT002",
            "order_id": "ORD002",
        },
        {
            "_case": "STALE",
            "event_id": "EVT003",
            "order_id": "ORD003",
        },
        {
            "_case": "APPLIED",
            "event_id": "EVT004",
            "order_id": "ORD004",
        },
        {
            "_case": "REJECTED",
            "event_id": "EVT005",
            "order_id": "ORD004",
            "quantity": 5,
        },
    ]).select(
        "event_id",
        "order_id",
        "event_sequence",
        "event_timestamp",
        F.col("_event_hash").alias("event_hash"),
        F.col("_case").alias("status"),
    )

    # Prepare incoming CDC test scenarios

    incoming = prepare([
        {
            "_case": "exact_replay",
        },
        {
            "_case": "equivalent_replay",
            "event_id": "EVT010",
        },
        {
            "_case": "identity_conflict",
            "event_sequence": 2002,
        },
        {
            "_case": "ordering_conflict",
            "event_id": "EVT011",
            "quantity": 5,
        },
        {
            "_case": "combined_conflict",
            "quantity": 5,
        },
        {
            "_case": "new_event",
            "event_id": "EVT012",
            "order_id": "ORD005",
        },
        {
            "_case": "rejected_event_replay",
            "event_id": "EVT002",
            "order_id": "ORD002",
        },
        {
            "_case": "stale_event_replay",
            "event_id": "EVT003",
            "order_id": "ORD003",
        },
        {
            "_case": "canonical_event_replay",
            "event_id": "EVT004",
            "order_id": "ORD004",
        },
        {
            "_case": "ambiguous_historical_ordering",
            "event_id": "EVT013",
            "order_id": "ORD004",
        },
        {
            "_case": "equivalent_rejected_event",
            "event_id": "EVT014",
            "order_id": "ORD002",
        },
    ])

    expected = {
        "exact_replay": (
            "EXACT_REPLAY", set(), "APPLIED"
        ),
        "equivalent_replay": (
            "EQUIVALENT_REPLAY", set(), None
        ),
        "identity_conflict": (
            "CONFLICT", {"EVENT_ID_CONFLICT"}, "APPLIED"
        ),
        "ordering_conflict": (
            "CONFLICT", {"EVENT_ORDERING_CONFLICT"}, None
        ),
        "combined_conflict": (
            "CONFLICT",
            {"EVENT_ID_CONFLICT", "EVENT_ORDERING_CONFLICT"},
            "APPLIED",
        ),
        "new_event": (
            "NEW", set(), None
        ),
        "rejected_event_replay": (
            "EXACT_REPLAY", set(), "REJECTED"
        ),
        "stale_event_replay": (
            "EXACT_REPLAY", set(), "STALE"
        ),
        "canonical_event_replay": (
            "EXACT_REPLAY", set(), "APPLIED"
        ),
        "ambiguous_historical_ordering": (
            "CONFLICT", {"EVENT_ORDERING_CONFLICT"}, None
        ),
        "equivalent_rejected_event": (
            "EQUIVALENT_REPLAY", set(), None
        ),
    }

    results = compare_with_event_ledger(
        incoming,
        ledger,
    ).select(
        "_case",
        "_historical_status",
        "_dq_errors",
        "_ledger_status",
    ).collect()

    assert len(results) == len(expected), (
        "Historical comparison changed input cardinality"
    )

    assert {row["_case"] for row in results} == set(expected)

    for row in sorted(results, key=lambda row: row["_case"]):
        actual = (
            row["_historical_status"],
            set(row["_dq_errors"]),
            row["_ledger_status"],
        )

        assert actual == expected[row["_case"]], (
            f"{row['_case']}: "
            f"expected={expected[row['_case']]}, "
            f"actual={actual}"
        )

        print(f"{row['_case']}: PASS")

    print("HISTORICAL CDC TESTS: 11/11 PASS")

# ============================================================
# Step 34.7.2 — CDC Edge-Case Tests
# Purpose: Validate tied duplicates, mixed invalid events,
# conflict propagation and input cardinality.
# ============================================================

def run_cdc_edge_case_tests(spark):

    from src.cdc_deduplication import classify_batch_events

    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

    base_event = {
        "event_id": "EVT001",
        "operation": "I",
        "event_sequence": 2001,
        "event_timestamp": timestamp,
        "order_id": "ORD001",
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
        "_source_file": "cdc_001.csv",
    }

    schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("_source_file", StringType(), False),
        StructField("_case", StringType(), False),
    ])

    scenarios = [
        # Identical records from the same source file
        {"_case": "tied_duplicates"},
        {"_case": "tied_duplicates"},
        {"_case": "tied_duplicates"},

        # Equivalent event with a different event ID
        {
            "_case": "equivalent_duplicate",
            "event_id": "EVT002",
        },

        # Conflicting event identity
        {
            "_case": "identity_conflict",
            "event_id": "EVT003",
            "order_id": "ORD002",
        },
        {
            "_case": "identity_conflict",
            "event_id": "EVT003",
            "order_id": "ORD002",
            "event_sequence": 2002,
        },

        # Equivalent event associated with a conflict
        {
            "_case": "related_conflict",
            "event_id": "EVT004",
            "order_id": "ORD002",
        },

        # Valid and invalid payload sharing event identity
        {
            "_case": "mixed_identity_conflict",
            "event_id": "EVT005",
            "order_id": "ORD003",
        },
        {
            "_case": "mixed_identity_conflict",
            "event_id": "EVT005",
            "order_id": "ORD003",
            "quantity": 0,
        },

        # Independent invalid event
        {
            "_case": "invalid_event",
            "event_id": "EVT006",
            "order_id": "ORD004",
            "quantity": 0,
        },

        # Independent valid event
        {
            "_case": "valid_event",
            "event_id": "EVT007",
            "order_id": "ORD005",
        },
    ]

    source = spark.createDataFrame(
        [
            {**base_event, **scenario}
            for scenario in scenarios
        ],
        schema,
    )

    prepared = add_event_hash(
        validate_cdc_events(source)
    )

    results = classify_batch_events(prepared).collect()

    def get_case(name):
        return [
            row for row in results
            if row["_case"] == name
        ]

    # Test 1 — Tied duplicate records
    assert sorted(
        row["_duplicate_status"]
        for row in get_case("tied_duplicates")
    ) == [
        "EXACT_DUPLICATE",
        "EXACT_DUPLICATE",
        "UNIQUE",
    ]

    print("Tied duplicate classification: PASS")

    # Test 2 — Equivalent event
    assert get_case("equivalent_duplicate")[0][
        "_duplicate_status"
    ] == "EQUIVALENT_DUPLICATE"

    print("Equivalent duplicate classification: PASS")

    # Test 3 — Identity conflicts
    assert all(
        "EVENT_ID_CONFLICT" in row["_dq_errors"]
        and row["_duplicate_status"] == "NOT_ELIGIBLE"
        for row in get_case("identity_conflict")
    )

    print("Conflicting identity isolation: PASS")

    # Test 4 — Related semantic conflict
    row = get_case("related_conflict")[0]

    assert "RELATED_EVENT_CONFLICT" in row["_dq_errors"]
    assert row["_duplicate_status"] == "NOT_ELIGIBLE"

    print("Related semantic conflict: PASS")

    # Test 5 — Mixed valid and invalid identity
    assert all(
        "EVENT_ID_CONFLICT" in row["_dq_errors"]
        and row["_duplicate_status"] == "NOT_ELIGIBLE"
        for row in get_case("mixed_identity_conflict")
    )

    print("Mixed valid and invalid conflict: PASS")

    # Test 6 — Independent invalid event
    row = get_case("invalid_event")[0]

    assert "INVALID_QUANTITY" in row["_dq_errors"]
    assert row["_duplicate_status"] == "NOT_ELIGIBLE"

    print("Invalid event isolation: PASS")

    # Test 7 — Independent valid event
    row = get_case("valid_event")[0]

    assert not row["_dq_errors"]
    assert row["_duplicate_status"] == "UNIQUE"

    print("Valid event preservation: PASS")

    # Test 8 — Cardinality preservation
    assert len(results) == len(scenarios)

    print("Input cardinality preservation: PASS")

    print("CDC EDGE-CASE TESTS: 8/8 PASS")