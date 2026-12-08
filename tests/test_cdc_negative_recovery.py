# ============================================================
# Step 36.6.7 — Integrated Negative CDC Recovery Tests
#
# Purpose:
# - Validate mixed CDC outcomes in a single logical batch.
# - Verify canonical event ledger selection.
# - Verify deterministic rejection persistence.
# - Simulate interruption between ledger and rejection writes.
# - Validate restart recovery and exact replay.
# ============================================================

import hashlib
import json

from collections import Counter
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import uuid4

from pyspark.sql import functions as F

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA

from src.cdc_batch import (
    build_batch_id,
    get_delta_version,
    read_delta_snapshot,
    run_silver_cdc,
)

from src.cdc_execution import read_batch_header

import src.cdc_audit as cdc_audit_module


class SimulatedAuditInterruption(BaseException):
    pass


def run_cdc_negative_recovery_tests(
    spark,
    catalog,
    bronze,
    silver,
    audit,
):

    test_schema = (
        f"{catalog}.test_cdc_negative_{uuid4().hex[:12]}"
    )

    raw_table = f"{test_schema}.orders_cdc_raw"
    target_table = f"{test_schema}.orders"
    ledger_table = f"{test_schema}.cdc_event_ledger"
    rejection_table = f"{test_schema}.rejected_records"
    intent_table = f"{test_schema}.cdc_batch_intent"
    run_table = f"{test_schema}.pipeline_runs"
    file_table = f"{test_schema}.processed_files"

    source_file = "test_cases/orders_cdc_negative.csv"

    source_tables = {
        "orders_cdc_raw": f"{bronze}.orders_cdc_raw",
        "customers": f"{silver}.customers",
        "products": f"{silver}.products",
        "orders": f"{silver}.orders",
        "processed_files": f"{audit}.processed_files",
        "pipeline_runs": f"{audit}.pipeline_runs",
        "cdc_event_ledger": f"{audit}.cdc_event_ledger",
        "rejected_records": f"{audit}.rejected_records",
        "cdc_batch_intent": f"{audit}.cdc_batch_intent",
    }

    source_versions = {
        table: get_delta_version(spark, table)
        for table in source_tables.values()
    }

    def business_versions():

        return tuple(
            get_delta_version(spark, table)
            for table in [
                target_table,
                ledger_table,
                rejection_table,
            ]
        )

    def all_versions():

        return business_versions() + (
            get_delta_version(spark, intent_table),
            get_delta_version(spark, run_table),
        )

    def execute():

        return run_silver_cdc(
            spark=spark,
            bronze=test_schema,
            silver=test_schema,
            audit=test_schema,
            bronze_success_status="COMPLETED",
            initial_stage="SILVER_INITIAL",
        )

    # --------------------------------------------------------
    # Provision isolated tables
    # --------------------------------------------------------

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        for name, source in source_tables.items():

            destination = f"{test_schema}.{name}"

            spark.sql(f"""
                CREATE TABLE {destination}
                LIKE {source}
            """)

            # Copy the initial Silver baseline and run audit.
            # CDC inputs and audit outcomes remain isolated.

            if name in {
                "customers",
                "products",
                "orders",
                "pipeline_runs",
            }:

                snapshot = read_delta_snapshot(
                    spark,
                    source,
                    source_versions[source],
                )

                snapshot.write.mode(
                    "append"
                ).saveAsTable(destination)

        original_orders = read_delta_snapshot(
            spark,
            f"{silver}.orders",
            source_versions[f"{silver}.orders"],
        )

        assert original_orders.count() == 500

        baseline = (
            original_orders
            .filter(~F.col("is_deleted"))
            .orderBy("order_id")
            .first()
            .asDict()
        )

        order_id = baseline["order_id"]
        base_sequence = baseline["last_event_sequence"]

        base_timestamp = baseline[
            "last_event_timestamp"
        ]

        if base_timestamp.tzinfo is None:

            base_timestamp = base_timestamp.replace(
                tzinfo=timezone.utc
            )

        event_timestamp = (
            base_timestamp + timedelta(days=1)
        )

        new_quantity = baseline["quantity"] + 1

        unknown_order = (
            f"TEST_UNKNOWN_ORDER_{uuid4().hex[:8]}"
        )

        unknown_customer = (
            f"TEST_UNKNOWN_CUSTOMER_{uuid4().hex[:8]}"
        )

        assert original_orders.filter(
            F.col("order_id") == unknown_order
        ).count() == 0

        assert spark.table(
            f"{test_schema}.customers"
        ).filter(
            F.col("customer_id") == unknown_customer
        ).count() == 0

        # ----------------------------------------------------
        # Prepare controlled negative CDC inputs
        # ----------------------------------------------------

        payload = {
            "customer_id": baseline["customer_id"],
            "product_id": baseline["product_id"],
            "order_date": baseline["order_date"],
            "quantity": new_quantity,
            "unit_price": baseline["unit_price"],
            "order_status": "COMPLETED",
            "updated_at": event_timestamp,
        }

        def make_event(
            event_id,
            operation,
            sequence,
            target_order=order_id,
            timestamp=event_timestamp,
            **changes,
        ):

            event_payload = dict(payload)

            if operation == "D":

                event_payload = {
                    name: None
                    for name in payload
                }

            return {
                "event_id": event_id,
                "operation": operation,
                "event_sequence": sequence,
                "event_timestamp": timestamp,
                "order_id": target_order,
                **event_payload,
                **changes,
            }

        valid_update = make_event(
            "NEG_E01",
            "U",
            base_sequence + 10,
        )

        events = [

            # Valid UPDATE.

            valid_update,

            # Exact duplicate.

            dict(valid_update),

            # Equivalent event with different event ID.

            {
                **valid_update,
                "event_id": "NEG_E02",
            },

            # Stale event: same sequence, older timestamp.

            make_event(
                "NEG_E03",
                "U",
                base_sequence,
                timestamp=(
                    base_timestamp
                    - timedelta(seconds=1)
                ),
            ),

            # Invalid customer reference.

            make_event(
                "NEG_E04",
                "U",
                base_sequence + 20,
                customer_id=unknown_customer,
            ),

            # UPDATE for unknown order.

            make_event(
                "NEG_E05",
                "U",
                base_sequence + 25,
                target_order=unknown_order,
            ),

            # Conflicting identity and ordering.

            make_event(
                "NEG_E06",
                "U",
                base_sequence + 30,
                quantity=new_quantity + 1,
            ),

            make_event(
                "NEG_E06",
                "U",
                base_sequence + 30,
                quantity=new_quantity + 2,
            ),

            # Valid soft DELETE.

            make_event(
                "NEG_E07",
                "D",
                base_sequence + 40,
            ),

            # UPDATE after soft deletion.

            make_event(
                "NEG_E08",
                "U",
                base_sequence + 50,
            ),

            # Missing event identity.

            make_event(
                None,
                "U",
                base_sequence + 60,
            ),
        ]

        prepared_at = datetime.now(timezone.utc)

        raw_events = (
            spark.createDataFrame(
                events,
                ORDER_CDC_SCHEMA,
            )
            .withColumn(
                "_source_file",
                F.lit(source_file),
            )
            .withColumn(
                "_ingested_at",
                F.lit(prepared_at),
            )
            .withColumn(
                "_record_hash",
                F.sha2(
                    F.to_json(
                        F.struct(
                            *ORDER_CDC_SCHEMA.fieldNames()
                        ),
                        options={
                            "ignoreNullFields": "false",
                            "timeZone": "UTC",
                            "timestampFormat":
                                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
                        },
                    ),
                    256,
                ),
            )
            .select(*spark.table(raw_table).columns)
        )

        raw_events.write.mode(
            "append"
        ).saveAsTable(raw_table)

        # Register a deterministic synthetic input manifest.
        # No physical Landing file is required for this fixture.

        content_hash = hashlib.sha256(
            json.dumps(
                events,
                sort_keys=True,
                default=str,
            ).encode("utf-8")
        ).hexdigest()

        manifest = [{
            "dataset": "orders_cdc",
            "source_file": source_file,
            "content_hash": content_hash,
            "row_count": len(events),
        }]

        file_record = {
            **manifest[0],
            "status": "COMPLETED",
            "run_id": f"test_bronze_{uuid4().hex}",
            "processed_at": prepared_at,
        }

        spark.createDataFrame(
            [file_record],
            spark.table(file_table).schema,
        ).write.mode("append").saveAsTable(
            file_table
        )

        batch_id = build_batch_id(manifest)

        initial_versions = business_versions()

        assert spark.table(raw_table).count() == 11
        assert spark.table(intent_table).count() == 0
        assert spark.table(ledger_table).count() == 0
        assert spark.table(rejection_table).count() == 0

        print("Negative CDC fixture preparation: PASS")

        # ----------------------------------------------------
        # Inject interruption after the ledger commits
        # but before rejection persistence.
        # ----------------------------------------------------

        def interrupt_rejections(*args, **kwargs):

            raise SimulatedAuditInterruption(
                "AFTER_LEDGER_BEFORE_REJECTIONS"
            )

        with patch.object(
            cdc_audit_module,
            "persist_rejections",
            side_effect=interrupt_rejections,
        ):

            try:

                execute()

            except SimulatedAuditInterruption as exc:

                assert str(exc) == (
                    "AFTER_LEDGER_BEFORE_REJECTIONS"
                )

            else:

                raise AssertionError(
                    "Expected cross-audit interruption."
                )

        # ----------------------------------------------------
        # Test 1 — Mixed CDC outcome reconciliation
        # ----------------------------------------------------

        header = read_batch_header(
            spark,
            intent_table,
            batch_id,
        )

        metrics = header["batch_metrics"].asDict()

        assert metrics == {
            "input_count": 11,
            "accepted_count": 2,
            "rejected_count": 6,
            "duplicate_count": 2,
            "stale_count": 1,
        }, metrics

        print("Mixed CDC outcome reconciliation: PASS")

        # ----------------------------------------------------
        # Test 2 — Verify interrupted transaction boundary
        # ----------------------------------------------------

        interrupted_versions = business_versions()

        assert header["status"] == "APPLIED"

        assert interrupted_versions == (
            initial_versions[0] + 1,
            initial_versions[1] + 1,
            initial_versions[2],
        )

        assert spark.table(ledger_table).count() == 7

        assert spark.table(rejection_table).count() == 0

        assert spark.table(run_table).filter(
            (F.col("batch_id") == batch_id)
            & (F.col("stage") == "SILVER_CDC")
            & (F.col("status") == "RUNNING")
        ).count() == 1

        print("Cross-audit interruption protection: PASS")

        # ----------------------------------------------------
        # Test 3 — Verify canonical event ledger
        # ----------------------------------------------------

        ledger = {
            row["event_id"]: row["status"]

            for row in spark.table(
                ledger_table
            ).select(
                "event_id",
                "status",
            ).collect()
        }

        assert ledger == {
            "NEG_E01": "APPLIED",
            "NEG_E02": "DUPLICATE",
            "NEG_E03": "STALE",
            "NEG_E04": "REJECTED",
            "NEG_E05": "REJECTED",
            "NEG_E07": "APPLIED",
            "NEG_E08": "REJECTED",
        }, ledger

        # Ambiguous event identities must not receive
        # arbitrary canonical ledger entries.

        assert "NEG_E06" not in ledger

        assert None not in ledger

        intent = spark.table(intent_table).filter(
            F.col("batch_id") == batch_id
        )

        planned_rejections = intent.filter(
            F.col("record_type") == "REJECTION"
        ).select("rejection_record.*")

        rejection_counts = Counter(
            row["event_id"]
            for row in planned_rejections.select(
                "event_id"
            ).collect()
        )

        assert rejection_counts == {
            "NEG_E04": 1,
            "NEG_E05": 1,
            "NEG_E06": 4,
            "NEG_E08": 1,
            None: 1,
        }, rejection_counts

        conflict_reasons = {
            row["reason_code"]

            for row in planned_rejections.filter(
                F.col("event_id") == "NEG_E06"
            ).select(
                "reason_code"
            ).collect()
        }

        assert conflict_reasons == {
            "EVENT_ID_CONFLICT",
            "EVENT_ORDERING_CONFLICT",
        }

        print("Canonical ledger and rejection planning: PASS")

        # ----------------------------------------------------
        # Test 4 — Verify business state after mixed CDC
        # ----------------------------------------------------

        actual_order = (
            spark.table(target_table)
            .filter(F.col("order_id") == order_id)
            .first()
            .asDict()
        )

        assert actual_order["quantity"] == new_quantity

        assert actual_order["is_deleted"] is True

        assert actual_order["last_event_id"] == "NEG_E07"

        assert actual_order[
            "last_event_sequence"
        ] == base_sequence + 40

        assert actual_order[
            "_created_at"
        ] == baseline["_created_at"]

        assert spark.table(target_table).count() == 500

        columns = SILVER_ORDER_SCHEMA.fieldNames()

        unchanged_before = original_orders.filter(
            F.col("order_id") != order_id
        ).select(*columns)

        unchanged_after = spark.table(
            target_table
        ).filter(
            F.col("order_id") != order_id
        ).select(*columns)

        assert unchanged_before.exceptAll(
            unchanged_after
        ).count() == 0

        assert unchanged_after.exceptAll(
            unchanged_before
        ).count() == 0

        print("Negative CDC business state protection: PASS")

        # ----------------------------------------------------
        # Test 5 — Restart and recover missing rejections
        # ----------------------------------------------------

        result = execute()

        assert result["status"] == "COMPLETED"

        assert result["batch_id"] == batch_id

        for name, value in metrics.items():

            assert result[name] == value

        assert result["merge_result"][
            "orders_requiring_merge"
        ] == 0

        assert result["audit_result"][
            "inserted_ledger_records"
        ] == 0

        assert result["audit_result"][
            "inserted_rejection_records"
        ] == 8

        recovered_versions = business_versions()

        assert recovered_versions == (
            interrupted_versions[0],
            interrupted_versions[1],
            interrupted_versions[2] + 1,
        )

        print("Cross-audit restart recovery: PASS")

        # ----------------------------------------------------
        # Test 6 — Complete audit and run reconciliation
        # ----------------------------------------------------

        for record_type, payload_column, table in [
            ("EVENT", "event_outcome", ledger_table),
            (
                "REJECTION",
                "rejection_record",
                rejection_table,
            ),
        ]:

            expected = intent.filter(
                F.col("record_type") == record_type
            ).select(f"{payload_column}.*")

            actual = spark.table(table).select(
                *expected.columns
            )

            assert expected.exceptAll(
                actual
            ).count() == 0

            assert actual.exceptAll(
                expected
            ).count() == 0

        assert spark.table(ledger_table).count() == 7

        assert spark.table(rejection_table).count() == 8

        expected_order = intent.filter(
            F.col("record_type") == "ORDER"
        ).select("final_order_state.*").select(*columns)

        actual_order = spark.table(
            target_table
        ).filter(
            F.col("order_id") == order_id
        ).select(*columns)

        assert expected_order.exceptAll(
            actual_order
        ).count() == 0

        assert actual_order.exceptAll(
            expected_order
        ).count() == 0

        header = read_batch_header(
            spark,
            intent_table,
            batch_id,
        )

        assert header["status"] == "COMPLETED"

        runs = spark.table(run_table).filter(
            (F.col("batch_id") == batch_id)
            & (F.col("stage") == "SILVER_CDC")
        )

        run_statuses = {
            row["status"]: row["count"]

            for row in runs.groupBy(
                "status"
            ).count().collect()
        }

        assert run_statuses == {
            "FAILED": 1,
            "COMPLETED": 1,
        }, run_statuses

        failed_run = runs.filter(
            F.col("status") == "FAILED"
        ).first()

        assert failed_run[
            "error_code"
        ] == "INTERRUPTED_RUN"

        completed_run = runs.filter(
            F.col("status") == "COMPLETED"
        ).first()

        for name, value in metrics.items():

            assert completed_run[name] == value

        print("Complete negative CDC reconciliation: PASS")

        # ----------------------------------------------------
        # Test 7 — Exact completed batch replay
        # ----------------------------------------------------

        before_replay = all_versions()

        replay = execute()

        assert replay == {
            "status": "SKIPPED",
            "reason": "NO_NEW_CDC_FILES",
            "input_count": 0,
        }, replay

        assert all_versions() == before_replay

        print("Negative CDC replay protection: PASS")

        # ----------------------------------------------------
        # Test 8 — Verify operational tables remain unchanged
        # ----------------------------------------------------

        for table, version in source_versions.items():

            assert get_delta_version(
                spark,
                table,
            ) == version

        print("Operational table protection: PASS")

        # ----------------------------------------------------
        # Final test evidence
        # ----------------------------------------------------

        print(f"CDC metrics: {metrics}")
        print(f"Canonical ledger outcomes: {ledger}")
        print(f"Rejection records: {sum(rejection_counts.values())}")
        print(f"Execution attempts: {run_statuses}")
        print(f"Recovery MERGE: {result['merge_result']}")
        print(f"Recovery audit: {result['audit_result']}")
        print(f"Replay result: {replay}")

        print(
            "NEGATIVE CDC RECOVERY TESTS: 8/8 PASS"
        )

    finally:

        spark.sql(
            f"DROP SCHEMA {test_schema} CASCADE"
        )

        assert not spark.catalog.databaseExists(
            test_schema
        )

        print("Isolated test resource cleanup: PASS")