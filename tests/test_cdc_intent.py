# ============================================================
# Step 36.4.2 — Durable Recovery Intent Tests
#
# Purpose:
# - Validate atomic recovery intent persistence.
# - Verify canonical event and rejection records.
# - Preserve starting states and creation timestamps.
# - Prevent duplicate and overlapping batch preparation.
# ============================================================

from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    ArrayType,
)

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_transformations import prepare_silver_records
from src.cdc_deduplication import add_event_hash
from src.cdc_intent import persist_cdc_intent


def run_cdc_intent_tests(spark, catalog, audit):

    original_time = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    prepared_at = datetime(
        2026, 1, 2, tzinfo=timezone.utc
    )

    batch_id = "test_cdc_batch_001"

    test_schema = (
        f"{catalog}.test_cdc_intent_{uuid4().hex[:12]}"
    )

    intent_table = f"{test_schema}.cdc_batch_intent"

    payload = {
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": original_time,
    }

    outcome_schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("_source_file", StringType(), False),
        StructField(
            "_dq_errors",
            ArrayType(StringType()),
            False,
        ),
        StructField("_ledger_status", StringType(), True),
        StructField("_duplicate_status", StringType(), False),
        StructField("_outcome_status", StringType(), False),
        StructField("_outcome_reason", StringType(), True),
    ])

    def make_event(
        event_id,
        order_id,
        operation,
        sequence,
        quantity,
        status,
        reason=None,
        duplicate_status="UNIQUE",
        ledger_status=None,
    ):

        return {
            **payload,
            "event_id": event_id,
            "order_id": order_id,
            "operation": operation,
            "event_sequence": sequence,
            "event_timestamp": prepared_at,
            "quantity": quantity,
            "_source_file": "cdc_001.csv",
            "_dq_errors": (
                [reason] if status == "REJECTED" else []
            ),
            "_ledger_status": ledger_status,
            "_duplicate_status": duplicate_status,
            "_outcome_status": status,
            "_outcome_reason": reason,
        }

    # --------------------------------------------------------
    # Prepare synthetic event outcomes
    # --------------------------------------------------------

    records = [
        make_event(
            "E01", "ORD001", "U", 101, 5,
            "APPLIED",
        ),
        make_event(
            "E01", "ORD001", "U", 101, 5,
            "DUPLICATE", "EXACT_DUPLICATE",
            "EXACT_DUPLICATE",
        ),
        make_event(
            "E02", "ORD002", "U", 102, 4,
            "REJECTED", "ORDER_NOT_FOUND",
        ),
        make_event(
            "E02", "ORD002", "U", 102, 4,
            "DUPLICATE", "EXACT_DUPLICATE",
            "EXACT_DUPLICATE",
        ),
        make_event(
            "E03", "ORD003", "I", 103, 3,
            "REJECTED", "EVENT_ID_CONFLICT",
            "NOT_ELIGIBLE",
        ),
        make_event(
            "E03", "ORD003", "I", 103, 7,
            "REJECTED", "EVENT_ID_CONFLICT",
            "NOT_ELIGIBLE",
        ),
        make_event(
            None, "ORD004", "I", 104, 2,
            "REJECTED", "INVALID_EVENT_ID",
            "NOT_ELIGIBLE",
        ),
        make_event(
            "E04", "ORD001", "U", 100, 2,
            "DUPLICATE", "EXACT_REPLAY",
            ledger_status="APPLIED",
        ),
        make_event(
            "E05", "ORD005", "I", 105, 8,
            "APPLIED",
        ),
    ]

    outcomes = add_event_hash(
        spark.createDataFrame(
            records,
            outcome_schema,
        )
    )

    # --------------------------------------------------------
    # Prepare starting and final Silver order states
    # --------------------------------------------------------

    business_schema = StructType([
        field
        for field in SILVER_ORDER_SCHEMA.fields
        if not field.name.startswith("_")
    ])

    def make_state(
        order_id,
        quantity,
        event_id,
        sequence,
        timestamp,
    ):

        return {
            **{
                name: value
                for name, value in payload.items()
                if name != "updated_at"
            },
            "order_id": order_id,
            "quantity": quantity,
            "source_updated_at": original_time,
            "is_deleted": False,
            "last_event_id": event_id,
            "last_event_sequence": sequence,
            "last_event_timestamp": timestamp,
        }

    starting_business = spark.createDataFrame(
        [
            make_state(
                "ORD001", 2, None, 100, original_time
            )
        ],
        business_schema,
    )

    current_orders = (
        prepare_silver_records(
            starting_business,
            SILVER_ORDER_SCHEMA,
        )
        .withColumn(
            "_created_at", F.lit(original_time)
        )
        .withColumn(
            "_updated_at", F.lit(original_time)
        )
    )

    final_states = spark.createDataFrame(
        [
            make_state(
                "ORD001", 5, "E01", 101, prepared_at
            ),
            make_state(
                "ORD005", 8, "E05", 105, prepared_at
            ),
        ],
        business_schema,
    )

    manifest = [{
        "dataset": "orders_cdc",
        "source_file": "cdc_001.csv",
        "content_hash": "a" * 64,
        "row_count": len(records),
    }]

    versions = {
        "silver.orders": 1,
        "audit.cdc_event_ledger": 0,
        "audit.rejected_records": 0,
    }

    def persist(
        logical_batch_id=batch_id,
        input_manifest=manifest,
    ):

        return persist_cdc_intent(
            spark=spark,
            intent_table=intent_table,
            batch_id=logical_batch_id,
            input_manifest=input_manifest,
            starting_versions=versions,
            outcomes=outcomes,
            final_states=final_states,
            current_orders=current_orders,
            prepared_at=prepared_at,
        )

    def table_version():

        return spark.sql(
            f"DESCRIBE HISTORY {intent_table} LIMIT 1"
        ).first()["version"]

    def expect_failure(action, error_type, message):

        try:
            action()
        except error_type as exc:
            assert message in str(exc), str(exc)
        else:
            raise AssertionError(
                f"Expected failure: {message}"
            )

    # --------------------------------------------------------
    # Provision isolated test resources
    # --------------------------------------------------------

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        spark.sql(f"""
            CREATE TABLE {intent_table}
            LIKE {audit}.cdc_batch_intent
        """)

        initial_version = table_version()

        # Test 1 — Reject incorrect input reconciliation

        invalid_manifest = [{
            **manifest[0],
            "row_count": 999,
        }]

        expect_failure(
            lambda: persist(
                input_manifest=invalid_manifest
            ),
            ValueError,
            "CDC reconciliation failed",
        )

        assert table_version() == initial_version

        print("Input reconciliation protection: PASS")

        # Test 2 — Persist intent in one Delta commit

        persisted = persist().collect()

        assert table_version() == initial_version + 1

        assert len(persisted) == 10

        print("Atomic intent persistence: PASS")

        # Test 3 — Recovery record reconciliation

        counts = Counter(
            row["record_type"] for row in persisted
        )

        assert counts == {
            "HEADER": 1,
            "ORDER": 2,
            "EVENT": 3,
            "REJECTION": 4,
        }

        assert len({
            (
                row["batch_id"],
                row["record_type"],
                row["record_key"],
            )
            for row in persisted
        }) == len(persisted)

        print("Intent record reconciliation: PASS")

        # Test 4 — Header and batch metrics

        header = next(
            row for row in persisted
            if row["record_type"] == "HEADER"
        )

        assert header["status"] == "PREPARED"

        assert header["batch_metrics"].asDict() == {
            "input_count": 9,
            "accepted_count": 2,
            "rejected_count": 4,
            "duplicate_count": 3,
            "stale_count": 0,
        }

        assert header["starting_versions"] == versions
        assert header["input_manifest"][0]["row_count"] == 9

        print("Batch header and metrics: PASS")

        # Test 5 — Starting and final order states

        orders = {
            row["record_key"]: row
            for row in persisted
            if row["record_type"] == "ORDER"
        }

        existing = orders["ORD001"]
        new = orders["ORD005"]

        assert existing["starting_order_state"]["quantity"] == 2
        assert existing["final_order_state"]["quantity"] == 5

        assert new["starting_order_state"] is None
        assert new["final_order_state"]["quantity"] == 8

        print("Starting and final order states: PASS")

        # Test 6 — Creation timestamp preservation

        assert existing["final_order_state"][
            "_created_at"
        ] == existing["starting_order_state"][
            "_created_at"
        ]

        assert new["final_order_state"][
            "_created_at"
        ].replace(tzinfo=timezone.utc) == prepared_at

        assert all(
            row["final_order_state"][
                "_updated_at"
            ].replace(tzinfo=timezone.utc) == prepared_at
            for row in orders.values()
        )

        print("Order timestamp preservation: PASS")

        # Test 7 — Canonical ledger outcomes

        ledger = {
            row["record_key"]: row["event_outcome"]
            for row in persisted
            if row["record_type"] == "EVENT"
        }

        assert set(ledger) == {"E01", "E02", "E05"}

        assert ledger["E01"]["status"] == "APPLIED"
        assert ledger["E02"]["status"] == "REJECTED"
        assert ledger["E05"]["status"] == "APPLIED"

        assert ledger["E02"]["reason_code"] == (
            "ORDER_NOT_FOUND"
        )

        print("Canonical ledger selection: PASS")

        # Test 8 — Rejection persistence

        rejections = [
            row["rejection_record"]
            for row in persisted
            if row["record_type"] == "REJECTION"
        ]

        assert Counter(
            row["reason_code"]
            for row in rejections
        ) == {
            "ORDER_NOT_FOUND": 1,
            "EVENT_ID_CONFLICT": 2,
            "INVALID_EVENT_ID": 1,
        }

        assert len({
            row["rejection_id"]
            for row in rejections
        }) == 4

        print("Deterministic rejection records: PASS")

        # Test 9 — Duplicate batch preparation

        committed_version = table_version()

        expect_failure(
            persist,
            RuntimeError,
            "Existing or incomplete CDC intent",
        )

        print("Duplicate batch protection: PASS")

        # Test 10 — Overlapping incomplete batch

        expect_failure(
            lambda: persist("test_cdc_batch_002"),
            RuntimeError,
            "Existing or incomplete CDC intent",
        )

        assert table_version() == committed_version

        assert spark.table(intent_table).count() == 10

        print("Incomplete batch protection: PASS")

        print("CDC RECOVERY INTENT TESTS: 10/10 PASS")

    finally:

        spark.sql(
            f"DROP SCHEMA {test_schema} CASCADE"
        )

        assert not spark.catalog.databaseExists(
            test_schema
        )

        print("Isolated test resource cleanup: PASS")