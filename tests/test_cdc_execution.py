# ============================================================
# Step 36.6.5 — Integrated CDC Execution and Recovery Tests
#
# Purpose:
# - Validate the complete CDC execution controller.
# - Test recovery at critical transaction boundaries.
# - Verify business state and audit reconciliation.
# - Prevent duplicate effects during batch replay.
# ============================================================

from collections import Counter
from uuid import uuid4

from src.silver_initial import execute_silver_initial

from pyspark.sql import functions as F

from src.cdc_batch import (
    build_batch_id,
    get_delta_version,
    load_cdc_manifest,
    read_delta_snapshot,
    run_silver_cdc,
)

from src.cdc_execution import (
    execute_cdc_batch,
    read_batch_header,
)

from src.silver_schemas import SILVER_ORDER_SCHEMA


class SimulatedInterruption(BaseException):
    pass


def run_cdc_execution_tests(
    spark,
    catalog,
    bronze,
    silver,
    audit,
):

    test_schema = (
        f"{catalog}.test_cdc_execution_{uuid4().hex[:12]}"
    )

    target_table = f"{test_schema}.orders"
    ledger_table = f"{test_schema}.cdc_event_ledger"
    rejection_table = f"{test_schema}.rejected_records"
    intent_table = f"{test_schema}.cdc_batch_intent"
    run_table = f"{test_schema}.pipeline_runs"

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

     # Capture current operational versions for integrity checks.
    # Do not use historical versions to construct test fixtures.

    source_versions = {
        table: get_delta_version(spark, table)
        for table in source_tables.values()
    }
    # --------------------------------------------------------
    # Helper functions
    # --------------------------------------------------------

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

    def execute(checkpoint=None):

        return run_silver_cdc(
            spark=spark,
            bronze=test_schema,
            silver=test_schema,
            audit=test_schema,
            bronze_success_status="COMPLETED",
            initial_stage="SILVER_INITIAL",
            on_checkpoint=checkpoint,
        )

    def fail_at(point, abrupt=False):

        def callback(name):

            if name == point:

                if abrupt:
                    raise SimulatedInterruption(point)

                raise RuntimeError(
                    f"SIMULATED_FAILURE: {point}"
                )

        return callback

    def expect_failure(
        action,
        error_type,
        message,
    ):

        try:

            action()

        except error_type as exc:

            assert message in str(exc), str(exc)

        else:

            raise AssertionError(
                f"Expected failure: {message}"
            )

    def batch_header():

        return read_batch_header(
            spark,
            intent_table,
            batch_id,
        )

    def run_statuses():

        rows = (
            spark.table(run_table)
            .filter(
                (F.col("batch_id") == batch_id)
                & (F.col("stage") == "SILVER_CDC")
            )
            .groupBy("status")
            .count()
            .collect()
        )

        return {
            row["status"]: row["count"]
            for row in rows
        }

    def verify_order_counts():

        counts = (
            spark.table(target_table)
            .agg(
                F.count("*").alias("total"),
                F.countDistinct(
                    "order_id"
                ).alias("unique"),
                F.count(
                    F.when(
                        F.col("is_deleted") == False,
                        1,
                    )
                ).alias("active"),
                F.count(
                    F.when(
                        F.col("is_deleted") == True,
                        1,
                    )
                ).alias("deleted"),
            )
            .first()
            .asDict()
        )

        assert counts == {
            "total": 503,
            "unique": 503,
            "active": 500,
            "deleted": 3,
        }, counts

        return counts

    # --------------------------------------------------------
    # Provision isolated copies of operational tables
    # --------------------------------------------------------

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

                # ----------------------------------------------------
        # Provision isolated regression tables.
        # Rebuild initial state without historical time travel.
        # ----------------------------------------------------

        for name, source in source_tables.items():

            destination = f"{test_schema}.{name}"

            spark.sql(f"""
                CREATE TABLE {destination}
                LIKE {source}
            """)

            # Copy only the required Bronze CDC data
            # and source-file processing metadata.

            if name in {
                "orders_cdc_raw",
                "processed_files",
            }:

                spark.table(source).write.mode(
                    "append"
                ).saveAsTable(destination)

        # ----------------------------------------------------
        # Reconstruct initial Silver state using existing
        # production transformations and immutable Bronze data.
        # ----------------------------------------------------

        expected_initial_counts = {
            "customers": 100,
            "products": 30,
            "orders": 500,
        }

        bronze_sources = {
            dataset: spark.table(
                f"{bronze}.{dataset}_raw"
            )
            for dataset in expected_initial_counts
        }

        manifest_rows = [
            {
                "dataset": dataset,
                "row_count": expected_count,
            }
            for dataset, expected_count
            in expected_initial_counts.items()
        ]

        initial_result = execute_silver_initial(
            spark=spark,
            silver=test_schema,
            audit=test_schema,
            batch_id=f"regression-initial-{uuid4().hex}",
            manifest_rows=manifest_rows,
            bronze_sources=bronze_sources,
            total_input_count=sum(
                expected_initial_counts.values()
            ),
        )

        assert initial_result == "COMPLETED"

        assert spark.table(rejection_table).count() == 0

        print(
            "Reconstructed initial Silver baseline: PASS"
        )

        assert spark.table(target_table).count() == 500

        assert spark.table(
            f"{test_schema}.customers"
        ).count() == 100

        assert spark.table(
            f"{test_schema}.products"
        ).count() == 30

        assert spark.table(intent_table).count() == 0

        assert spark.table(ledger_table).count() == 0

        manifest = load_cdc_manifest(
            spark.table(
                f"{test_schema}.processed_files"
            ),
            "COMPLETED",
        )

        assert len(manifest) == 3

        assert sum(
            item["row_count"]
            for item in manifest
        ) == 15

        batch_id = build_batch_id(manifest)

        baseline_versions = business_versions()

        print("Isolated baseline preparation: PASS")

        # ----------------------------------------------------
        # Test 1 — Failure before intent persistence
        # ----------------------------------------------------

        def fail_preparation(prepared_at):

            raise RuntimeError(
                "SIMULATED_FAILURE: before_intent"
            )

        expect_failure(
            lambda: execute_cdc_batch(
                spark=spark,
                silver=test_schema,
                audit=test_schema,
                batch_id=batch_id,
                prepare_intent=fail_preparation,
            ),
            RuntimeError,
            "before_intent",
        )

        assert batch_header() is None

        assert business_versions() == baseline_versions

        assert run_statuses() == {
            "FAILED": 1,
        }

        print("Recovery before intent persistence: PASS")

        # ----------------------------------------------------
        # Test 2 — Failure after durable intent persistence
        # ----------------------------------------------------

        expect_failure(
            lambda: execute(
                fail_at("after_intent")
            ),
            RuntimeError,
            "after_intent",
        )

        header = batch_header()

        assert header["status"] == "FAILED"

        metrics = header["batch_metrics"].asDict()

        assert metrics["input_count"] == 15

        assert sum([
            metrics["accepted_count"],
            metrics["rejected_count"],
            metrics["duplicate_count"],
            metrics["stale_count"],
        ]) == 15

        assert business_versions() == baseline_versions

        intent_record_count = spark.table(
            intent_table
        ).count()

        assert intent_record_count > 1

        assert run_statuses() == {
            "FAILED": 2,
        }

        print("Recovery after intent persistence: PASS")

        # ----------------------------------------------------
        # Test 3 — Abrupt interruption after Silver MERGE
        # ----------------------------------------------------

        expect_failure(
            lambda: execute(
                fail_at(
                    "after_merge",
                    abrupt=True,
                )
            ),
            SimulatedInterruption,
            "after_merge",
        )

        assert batch_header()["status"] == "APPLYING"

        merged_versions = business_versions()

        assert merged_versions == (
            baseline_versions[0] + 1,
            baseline_versions[1],
            baseline_versions[2],
        )

        assert run_statuses() == {
            "FAILED": 2,
            "RUNNING": 1,
        }

        order_counts = verify_order_counts()

        assert spark.table(ledger_table).count() == 0

        print("Recovery after Silver MERGE: PASS")

        # ----------------------------------------------------
        # Test 4 — Failure after audit persistence
        # ----------------------------------------------------

        expect_failure(
            lambda: execute(
                fail_at("after_audit")
            ),
            RuntimeError,
            "after_audit",
        )

        assert batch_header()["status"] == "FAILED"

        audited_versions = business_versions()

        # Silver must not receive a duplicate MERGE.

        assert (
            audited_versions[0]
            == merged_versions[0]
        )

        assert run_statuses() == {
            "FAILED": 4,
        }

        assert spark.table(
            intent_table
        ).count() == intent_record_count

        intent = spark.table(intent_table).filter(
            F.col("batch_id") == batch_id
        )

        planned_ledger_count = intent.filter(
            F.col("record_type") == "EVENT"
        ).count()

        planned_rejection_count = intent.filter(
            F.col("record_type") == "REJECTION"
        ).count()

        assert spark.table(ledger_table).filter(
            F.col("batch_id") == batch_id
        ).count() == planned_ledger_count

        assert spark.table(rejection_table).filter(
            F.col("batch_id") == batch_id
        ).count() == planned_rejection_count

        print("Recovery after audit persistence: PASS")

        # ----------------------------------------------------
        # Test 5 — Interruption after logical batch completion
        # ----------------------------------------------------

        expect_failure(
            lambda: execute(
                fail_at(
                    "after_completed",
                    abrupt=True,
                )
            ),
            SimulatedInterruption,
            "after_completed",
        )

        assert batch_header()["status"] == "COMPLETED"

        assert business_versions() == audited_versions

        assert run_statuses() == {
            "FAILED": 4,
            "RUNNING": 1,
        }

        print("Recovery after batch completion: PASS")

        # ----------------------------------------------------
        # Test 6 — Repair missing run completion
        # ----------------------------------------------------

        completed_intent_version = get_delta_version(
            spark,
            intent_table,
        )

        result = execute()

        assert result["status"] == "COMPLETED"

        assert result["recovered_run_audit"] is True

        assert result["batch_id"] == batch_id

        assert business_versions() == audited_versions

        assert get_delta_version(
            spark,
            intent_table,
        ) == completed_intent_version

        assert run_statuses() == {
            "FAILED": 5,
            "COMPLETED": 1,
        }

        for name, value in metrics.items():

            assert result[name] == value

        print("Run audit repair: PASS")

        # ----------------------------------------------------
        # Test 7 — Complete persisted state reconciliation
        # ----------------------------------------------------

        intent = spark.table(intent_table).filter(
            F.col("batch_id") == batch_id
        )

        expected_orders = intent.filter(
            F.col("record_type") == "ORDER"
        ).select("final_order_state.*")

        columns = SILVER_ORDER_SCHEMA.fieldNames()

        actual_orders = (
            spark.table(target_table)
            .join(
                expected_orders.select("order_id"),
                on="order_id",
                how="left_semi",
            )
            .select(*columns)
        )

        expected_orders = expected_orders.select(
            *columns
        )

        assert actual_orders.exceptAll(
            expected_orders
        ).count() == 0

        assert expected_orders.exceptAll(
            actual_orders
        ).count() == 0

        for record_type, payload, table in [
            ("EVENT", "event_outcome", ledger_table),
            (
                "REJECTION",
                "rejection_record",
                rejection_table,
            ),
        ]:

            expected = intent.filter(
                F.col("record_type") == record_type
            ).select(f"{payload}.*")

            actual = spark.table(table).filter(
                F.col("batch_id") == batch_id
            ).select(*expected.columns)

            assert actual.exceptAll(
                expected
            ).count() == 0

            assert expected.exceptAll(
                actual
            ).count() == 0

        completed_run = (
            spark.table(run_table)
            .filter(
                (F.col("batch_id") == batch_id)
                & (F.col("stage") == "SILVER_CDC")
                & (F.col("status") == "COMPLETED")
            )
            .first()
        )

        for name, value in metrics.items():

            assert completed_run[name] == value

        order_counts = verify_order_counts()

        print("Integrated final reconciliation: PASS")

        # ----------------------------------------------------
        # Test 8 — Completed logical batch replay
        # ----------------------------------------------------

        before_replay = all_versions()

        replay = execute()

        assert replay == {
            "status": "SKIPPED",
            "reason": "NO_NEW_CDC_FILES",
            "input_count": 0,
        }, replay

        assert all_versions() == before_replay

        assert run_statuses() == {
            "FAILED": 5,
            "COMPLETED": 1,
        }

        print("Completed batch replay protection: PASS")

        # ----------------------------------------------------
        # Verify operational tables remain unchanged
        # ----------------------------------------------------

        for table, version in source_versions.items():

            assert get_delta_version(
                spark,
                table,
            ) == version

        record_counts = Counter(
            row["record_type"]
            for row in intent.select(
                "record_type"
            ).collect()
        )

        print(f"Batch ID: {batch_id}")
        print(f"CDC metrics: {metrics}")
        print(f"Final order counts: {order_counts}")
        print(f"Intent record counts: {dict(record_counts)}")
        print(f"Execution attempts: {run_statuses()}")
        print(f"Replay result: {replay}")

        print("Operational table protection: PASS")
        print("INTEGRATED CDC EXECUTION TESTS: 8/8 PASS")

    finally:

        spark.sql(
            f"DROP SCHEMA {test_schema} CASCADE"
        )

        assert not spark.catalog.databaseExists(
            test_schema
        )

        print("Isolated test resource cleanup: PASS")