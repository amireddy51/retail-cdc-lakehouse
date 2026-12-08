# ============================================================
# Step 36.5.2 — CDC Audit Persistence Tests
#
# Purpose:
# - Validate immutable terminal event outcomes.
# - Verify recovery from partially persisted audit records.
# - Prevent conflicting audit writes.
# - Verify replay without additional Delta commits.
# ============================================================

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F

from src.cdc_audit import (
    prepare_audit_records,
    persist_cdc_audit,
)


def run_cdc_audit_tests(spark, catalog, audit):

    prepared_at = datetime(
        2026, 1, 2, tzinfo=timezone.utc
    )

    batch_id = "test_cdc_audit_001"

    test_schema = (
        f"{catalog}.test_cdc_audit_{uuid4().hex[:12]}"
    )

    intent_table = f"{test_schema}.cdc_batch_intent"
    ledger_table = f"{test_schema}.cdc_event_ledger"
    rejection_table = f"{test_schema}.rejected_records"

    # --------------------------------------------------------
    # Prepare synthetic terminal event outcomes
    # --------------------------------------------------------

    def make_event(
        event_id,
        order_id,
        sequence,
        status,
        reason=None,
    ):

        return {
            "event_id": event_id,
            "order_id": order_id,
            "event_sequence": sequence,
            "event_timestamp": prepared_at,
            "operation": "U",
            "event_hash": (
                f"{sequence:064x}"
            ),
            "batch_id": batch_id,
            "status": status,
            "reason_code": reason,
            "processed_at": prepared_at,
        }

    events = [
        make_event(
            "E01", "ORD001", 101, "APPLIED"
        ),
        make_event(
            "E02", "ORD002", 102,
            "REJECTED", "ORDER_NOT_FOUND"
        ),
        make_event(
            "E03", "ORD003", 103,
            "STALE", "STALE_EVENT"
        ),
    ]

    # --------------------------------------------------------
    # Prepare deterministic rejection fixtures
    # --------------------------------------------------------

    rejections = [
        {
            "rejection_id": "a" * 64,
            "dataset": "orders_cdc",
            "source_file": "cdc_001.csv",
            "record_key": "ORD002",
            "event_id": "E02",
            "reason_code": "ORDER_NOT_FOUND",
            "record_payload": '{"order_id":"ORD002"}',
            "batch_id": batch_id,
            "rejected_at": prepared_at,
        },
        {
            "rejection_id": "b" * 64,
            "dataset": "orders_cdc",
            "source_file": "cdc_002.csv",
            "record_key": "ORD004",
            "event_id": None,
            "reason_code": "INVALID_EVENT_ID",
            "record_payload": '{"order_id":"ORD004"}',
            "batch_id": batch_id,
            "rejected_at": prepared_at,
        },
    ]

    def table_version(table):

        return spark.sql(
            f"DESCRIBE HISTORY {table} LIMIT 1"
        ).first()["version"]

    def versions():

        return (
            table_version(ledger_table),
            table_version(rejection_table),
        )

    def execute_audit():

        return persist_cdc_audit(
            spark=spark,
            intent_table=intent_table,
            ledger_table=ledger_table,
            rejection_table=rejection_table,
            batch_id=batch_id,
        )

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

        for target, source in [
            (intent_table, f"{audit}.cdc_batch_intent"),
            (ledger_table, f"{audit}.cdc_event_ledger"),
            (rejection_table, f"{audit}.rejected_records"),
        ]:

            spark.sql(f"""
                CREATE TABLE {target}
                LIKE {source}
            """)

        ledger_schema = spark.table(ledger_table).schema
        rejection_schema = spark.table(rejection_table).schema
        intent_schema = spark.table(intent_table).schema

        expected_ledger = spark.createDataFrame(
            events,
            ledger_schema,
        )

        expected_rejections = spark.createDataFrame(
            rejections,
            rejection_schema,
        )

        # Prepare the durable recovery intent fixture.

        def intent_record(
            record_type,
            record_key,
            **payload,
        ):

            return {
                **{
                    field.name: None
                    for field in intent_schema.fields
                },
                "batch_id": batch_id,
                "record_type": record_type,
                "record_key": record_key,
                "created_at": prepared_at,
                "updated_at": prepared_at,
                **payload,
            }

        intent_rows = [
            intent_record(
                "HEADER",
                "HEADER",
                status="PREPARED",
            )
        ]

        intent_rows.extend([
            intent_record(
                "EVENT",
                event["event_id"],
                event_outcome=event,
            )
            for event in events
        ])

        intent_rows.extend([
            intent_record(
                "REJECTION",
                rejection["rejection_id"],
                rejection_record=rejection,
            )
            for rejection in rejections
        ])

        spark.createDataFrame(
            intent_rows,
            intent_schema,
        ).write.mode("append").saveAsTable(
            intent_table
        )

        # ----------------------------------------------------
        # Test 1 — Lifecycle protection
        # ----------------------------------------------------

        before = versions()

        expect_failure(
            execute_audit,
            RuntimeError,
            "CDC batch must be in APPLIED status",
        )

        assert versions() == before

        print("Audit lifecycle protection: PASS")

        spark.sql(f"""
            UPDATE {intent_table}
            SET status = 'APPLIED'
            WHERE batch_id = '{batch_id}'
              AND record_type = 'HEADER'
        """)

        intent = spark.table(intent_table)

        # ----------------------------------------------------
        # Test 2 — Duplicate audit intent keys
        # ----------------------------------------------------

        duplicate_intent = intent.unionByName(
            intent.filter(
                (F.col("record_type") == "EVENT")
                & (F.col("record_key") == "E01")
            )
        )

        expect_failure(
            lambda: prepare_audit_records(
                intent=duplicate_intent,
                target=spark.table(ledger_table),
                record_type="EVENT",
                payload_column="event_outcome",
                key="event_id",
                batch_id=batch_id,
            ),
            ValueError,
            "Invalid persisted EVENT intent",
        )

        print("Duplicate audit intent protection: PASS")

        # ----------------------------------------------------
        # Test 3 — Invalid audit payload
        # ----------------------------------------------------

        invalid_intent = intent.withColumn(
            "event_outcome",
            F.when(
                F.col("record_key") == "E01",
                F.lit(None).cast(ledger_schema),
            ).otherwise(F.col("event_outcome")),
        )

        expect_failure(
            lambda: prepare_audit_records(
                intent=invalid_intent,
                target=spark.table(ledger_table),
                record_type="EVENT",
                payload_column="event_outcome",
                key="event_id",
                batch_id=batch_id,
            ),
            ValueError,
            "Invalid persisted EVENT intent",
        )

        print("Invalid audit payload protection: PASS")

        # ----------------------------------------------------
        # Test 4 — Conflicting terminal ledger outcome
        # ----------------------------------------------------

        expected_ledger.filter(
            F.col("event_id") == "E01"
        ).withColumn(
            "status",
            F.lit("REJECTED"),
        ).write.mode("append").saveAsTable(
            ledger_table
        )

        before = versions()

        expect_failure(
            execute_audit,
            RuntimeError,
            "Conflicting persisted audit state: event_id",
        )

        assert versions() == before

        print("Terminal ledger immutability: PASS")

        # Restore the isolated ledger fixture.

        spark.sql(f"""
            UPDATE {ledger_table}
            SET status = 'APPLIED'
            WHERE event_id = 'E01'
        """)

        # ----------------------------------------------------
        # Test 5 — Conflicting rejection record
        # ----------------------------------------------------

        expected_rejections.filter(
            F.col("event_id") == "E02"
        ).withColumn(
            "reason_code",
            F.lit("UNEXPECTED_REASON"),
        ).write.mode("append").saveAsTable(
            rejection_table
        )

        before = versions()

        expect_failure(
            execute_audit,
            RuntimeError,
            "Conflicting persisted audit state: rejection_id",
        )

        assert versions() == before

        assert spark.table(ledger_table).count() == 1

        print("Rejection conflict protection: PASS")

        # Restore the isolated rejection fixture.

        spark.sql(f"""
            UPDATE {rejection_table}
            SET reason_code = 'ORDER_NOT_FOUND'
            WHERE event_id = 'E02'
        """)

        # ----------------------------------------------------
        # Test 6 — Recover partially persisted audit records
        # ----------------------------------------------------

        before = versions()

        result = execute_audit()

        assert result == {
            "planned_ledger_records": 3,
            "existing_ledger_records": 1,
            "inserted_ledger_records": 2,
            "verified_ledger_records": 3,

            "planned_rejection_records": 2,
            "existing_rejection_records": 1,
            "inserted_rejection_records": 1,
            "verified_rejection_records": 2,
        }, result

        assert versions() == (
            before[0] + 1,
            before[1] + 1,
        )

        print("Partial audit recovery: PASS")

        # ----------------------------------------------------
        # Test 7 — Complete audit reconciliation
        # ----------------------------------------------------

        for expected, table in [
            (expected_ledger, ledger_table),
            (expected_rejections, rejection_table),
        ]:

            actual = spark.table(table).select(
                *expected.columns
            )

            assert actual.exceptAll(expected).count() == 0
            assert expected.exceptAll(actual).count() == 0

        print("Complete audit reconciliation: PASS")

        # ----------------------------------------------------
        # Test 8 — Exact replay without additional commits
        # ----------------------------------------------------

        committed_versions = versions()

        replay = execute_audit()

        assert replay == {
            "planned_ledger_records": 3,
            "existing_ledger_records": 3,
            "inserted_ledger_records": 0,
            "verified_ledger_records": 3,

            "planned_rejection_records": 2,
            "existing_rejection_records": 2,
            "inserted_rejection_records": 0,
            "verified_rejection_records": 2,
        }, replay

        assert versions() == committed_versions

        print("Exact audit replay: PASS")

        print(f"Initial recovery result: {result}")
        print(f"Replay result: {replay}")

        print("CDC AUDIT PERSISTENCE TESTS: 8/8 PASS")

    finally:

        spark.sql(
            f"DROP SCHEMA {test_schema} CASCADE"
        )

        assert not spark.catalog.databaseExists(
            test_schema
        )

        print("Isolated test resource cleanup: PASS")