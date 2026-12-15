# ============================================================
# Step 48.4.1 — Shared Audit and Stage Isolation Tests
#
# Purpose:
# - Validate backward-compatible Silver audit behavior.
# - Validate Gold execution auditing.
# - Protect execution-stage isolation.
# - Verify abandoned-run recovery.
# ============================================================

from uuid import uuid4

from src.gold_publication import prepare_gold_publication

from pyspark.sql import functions as F

from src.cdc_execution import (
    start_pipeline_run,
    finish_pipeline_run,
    recover_abandoned_runs,
)

from src.cdc_batch import (
    get_delta_version,
    read_delta_snapshot,
)

from src.gold_schemas import (
    GOLD_TABLE_SCHEMAS,
    GOLD_PUBLICATION_SCHEMA,
)

from src.gold_execution import run_gold_pipeline

from src.gold_publication import (
    read_gold_publication,
    read_published_gold,
)



def run_gold_audit_tests(spark, catalog: str) -> dict:

    test_schema = (
        f"{catalog}.test_gold_audit_{uuid4().hex[:10]}"
    )

    run_table = f"{test_schema}.pipeline_runs"

    source_schema = spark.table(
        f"{catalog}.audit.pipeline_runs"
    ).schema

    passed = []

    def read_run(run_id):

        rows = (
            spark.table(run_table)
            .filter(F.col("run_id") == run_id)
            .limit(2)
            .collect()
        )

        assert len(rows) == 1

        return rows[0]

    def record_pass(test_name):

        passed.append(test_name)
        print(f"{test_name}: PASS")

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        spark.createDataFrame(
            [],
            source_schema,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(run_table)

        # ----------------------------------------------------
        # GA01 — Default Silver stage compatibility
        # ----------------------------------------------------

        silver_run = str(uuid4())

        start_pipeline_run(
            spark,
            run_table,
            "silver_batch",
            silver_run,
        )

        row = read_run(silver_run)

        assert row.stage == "SILVER_CDC"
        assert row.status == "RUNNING"
        assert row.started_at is not None

        record_pass("GA01_DEFAULT_SILVER_STAGE")

        # ----------------------------------------------------
        # GA02 — Explicit Gold execution stage
        # ----------------------------------------------------

        gold_run = str(uuid4())

        start_pipeline_run(
            spark,
            run_table,
            "gold_batch",
            gold_run,
            stage="GOLD",
        )

        row = read_run(gold_run)

        assert row.stage == "GOLD"
        assert row.status == "RUNNING"

        record_pass("GA02_EXPLICIT_GOLD_STAGE")

        # ----------------------------------------------------
        # GA03 — Gold completion and metrics
        # ----------------------------------------------------

        finish_pipeline_run(
            spark=spark,
            run_table=run_table,
            run_id=gold_run,
            status="COMPLETED",
            metrics={
                "input_count": 10,
                "accepted_count": 10,
                "rejected_count": 0,
            },
            duration_seconds=2.5,
            stage="GOLD",
        )

        row = read_run(gold_run)

        assert row.status == "COMPLETED"
        assert row.input_count == 10
        assert row.accepted_count == 10
        assert row.rejected_count == 0
        assert row.duration_seconds == 2.5
        assert row.completed_at is not None
        assert row.duplicate_count is None
        assert row.stale_count is None

        record_pass("GA03_GOLD_COMPLETION_METRICS")

        # ----------------------------------------------------
        # GA04 — Reject cross-stage audit updates
        # ----------------------------------------------------

        blocked = False

        try:

            finish_pipeline_run(
                spark=spark,
                run_table=run_table,
                run_id=silver_run,
                status="COMPLETED",
                metrics=None,
                duration_seconds=1.0,
                stage="GOLD",
            )

        except RuntimeError as exc:

            assert (
                "Pipeline run audit verification failed"
                in str(exc)
            )

            blocked = True

        assert blocked
        assert read_run(silver_run).status == "RUNNING"

        record_pass("GA04_CROSS_STAGE_UPDATE_BLOCKED")

        # ----------------------------------------------------
        # GA05 — Recover abandoned Gold execution
        # ----------------------------------------------------

        abandoned_gold = str(uuid4())

        start_pipeline_run(
            spark,
            run_table,
            "abandoned_gold_batch",
            abandoned_gold,
            stage="GOLD",
        )

        recover_abandoned_runs(
            spark,
            run_table,
            stage="GOLD",
        )

        row = read_run(abandoned_gold)

        assert row.status == "FAILED"
        assert row.error_code == "INTERRUPTED_RUN"
        assert row.completed_at is not None

        record_pass("GA05_GOLD_ABANDONED_RECOVERY")

        # ----------------------------------------------------
        # GA06 — Gold recovery protects other executions
        # ----------------------------------------------------

        assert read_run(silver_run).status == "RUNNING"
        assert read_run(gold_run).status == "COMPLETED"

        record_pass("GA06_GOLD_RECOVERY_ISOLATION")

        # ----------------------------------------------------
        # GA07 — Existing Silver completion behavior
        # ----------------------------------------------------

        finish_pipeline_run(
            spark=spark,
            run_table=run_table,
            run_id=silver_run,
            status="COMPLETED",
            metrics={
                "input_count": 5,
                "accepted_count": 3,
                "rejected_count": 1,
                "duplicate_count": 1,
                "stale_count": 0,
            },
            duration_seconds=1.5,
        )

        row = read_run(silver_run)

        assert row.stage == "SILVER_CDC"
        assert row.status == "COMPLETED"
        assert row.input_count == 5
        assert row.accepted_count == 3
        assert row.rejected_count == 1
        assert row.duplicate_count == 1
        assert row.stale_count == 0

        record_pass("GA07_SILVER_COMPLETION_COMPATIBILITY")

        # ----------------------------------------------------
        # GA08 — Default Silver recovery remains isolated
        # ----------------------------------------------------

        abandoned_silver = str(uuid4())
        pending_gold = str(uuid4())

        start_pipeline_run(
            spark,
            run_table,
            "abandoned_silver_batch",
            abandoned_silver,
        )

        start_pipeline_run(
            spark,
            run_table,
            "pending_gold_batch",
            pending_gold,
            stage="GOLD",
        )

        recover_abandoned_runs(
            spark,
            run_table,
        )

        assert read_run(abandoned_silver).status == "FAILED"
        assert (
            read_run(abandoned_silver).error_code
            == "INTERRUPTED_RUN"
        )

        assert read_run(pending_gold).status == "RUNNING"
        assert read_run(silver_run).status == "COMPLETED"
        assert read_run(gold_run).status == "COMPLETED"

        record_pass("GA08_SILVER_RECOVERY_ISOLATION")

        assert len(passed) == 8

        return {
            "total_tests": 8,
            "passed": len(passed),
            "failed": 0,
            "status": "PASS",
        }

    finally:

        spark.sql(
            f"DROP SCHEMA IF EXISTS {test_schema} CASCADE"
        )

        print("Temporary audit test resources cleaned up.")

# ============================================================
# Step 48.4.2 — Integrated Gold Execution and Replay Tests
#
# Purpose:
# - Validate complete Gold pipeline execution.
# - Independently reconcile financial results.
# - Verify publication and execution auditing.
# - Protect business-level replay safety.
# - Validate changed-input publication.
# - Protect previously published snapshots.
# ============================================================


def run_gold_execution_tests(spark, catalog: str) -> dict:

    test_schema = (
        f"{catalog}.test_gold_execution_{uuid4().hex[:10]}"
    )

    publication_table = f"{test_schema}.gold_publications"
    run_table = f"{test_schema}.pipeline_runs"

    model_version = "gold-integration-v1"

    gold_tables = {
        name: f"{test_schema}.{name}"
        for name in GOLD_TABLE_SCHEMAS
    }

    passed = []

    def record_pass(test_name):

        passed.append(test_name)
        print(f"{test_name}: PASS")

    def execute_pipeline():

        return run_gold_pipeline(
            spark=spark,
            silver=test_schema,
            gold=test_schema,
            audit=test_schema,
            model_version=model_version,
        )

    def read_release():

        return read_published_gold(
            spark,
            publication_table,
            set(gold_tables.values()),
        )

    def verify_completed_audit(batch_id, order_count):

        rows = (
            spark.table(run_table)
            .filter(
                (F.col("batch_id") == batch_id)
                & (F.col("stage") == "GOLD")
            )
            .limit(2)
            .collect()
        )

        assert len(rows) == 1

        row = rows[0]

        assert row.status == "COMPLETED"
        assert row.input_count == order_count
        assert row.accepted_count == order_count
        assert row.rejected_count == 0
        assert row.completed_at is not None
        assert row.duration_seconds >= 0

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        # ----------------------------------------------------
        # Prepare isolated Silver input snapshots.
        # Operational Silver tables are read-only.
        # ----------------------------------------------------

        for name in ("customers", "products", "orders"):

            source_table = f"{catalog}.silver.{name}"

            source_version = get_delta_version(
                spark,
                source_table,
            )

            read_delta_snapshot(
                spark,
                source_table,
                source_version,
            ).write.format("delta").mode(
                "error"
            ).saveAsTable(
                f"{test_schema}.{name}"
            )

        # Create isolated Gold tables.

        for name, schema in GOLD_TABLE_SCHEMAS.items():

            spark.createDataFrame(
                [],
                schema,
            ).write.format("delta").mode(
                "error"
            ).saveAsTable(gold_tables[name])

        # Create isolated publication manifest.

        spark.createDataFrame(
            [],
            GOLD_PUBLICATION_SCHEMA,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(publication_table)

        # Reuse the existing execution audit schema.

        audit_schema = spark.table(
            f"{catalog}.audit.pipeline_runs"
        ).schema

        spark.createDataFrame(
            [],
            audit_schema,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(run_table)

        # Independently calculate expected business totals
        # directly from isolated Silver orders.

        expected = spark.sql(
            f"""
            SELECT
                COUNT(*) AS order_count,
                COUNT_IF(is_deleted) AS deleted_count,
                COUNT_IF(
                    order_status = 'COMPLETED'
                    AND NOT is_deleted
                ) AS revenue_order_count,

                SUM(
                    CASE
                        WHEN order_status = 'COMPLETED'
                             AND NOT is_deleted
                        THEN quantity * unit_price
                        ELSE 0
                    END
                ) AS total_revenue,

                SUM(
                    CASE
                        WHEN order_status = 'COMPLETED'
                             AND NOT is_deleted
                        THEN CAST(quantity AS BIGINT)
                        ELSE 0
                    END
                ) AS units_sold

            FROM {test_schema}.orders
            """
        ).first()

        assert expected.order_count > 0
        assert expected.revenue_order_count > 0

        # ----------------------------------------------------
        # GE01 — Initial integrated publication
        # ----------------------------------------------------

        first = execute_pipeline()

        assert first["status"] == "PUBLISHED"

        first_batch_id = first["batch_id"]

        first_manifest = read_gold_publication(
            spark,
            publication_table,
            first_batch_id,
        )

        assert first_manifest.status == "PUBLISHED"

        assert set(
            first_manifest.published_versions
        ) == set(gold_tables.values())

        assert spark.table(publication_table).count() == 1

        first_release = read_release()

        assert first_release["batch_id"] == first_batch_id

        record_pass("GE01_INITIAL_PUBLICATION")

        # ----------------------------------------------------
        # GE02 — Independent business reconciliation
        # ----------------------------------------------------

        tables = first_release["tables"]

        facts = tables["fact_orders"]

        fact_summary = facts.agg(
            F.count("*").alias("order_count"),
            F.sum("revenue_amount").alias("total_revenue"),
            F.sum("units_sold").alias("units_sold"),
        ).first()

        assert (
            fact_summary.order_count
            == expected.order_count
        )

        assert (
            fact_summary.total_revenue
            == expected.total_revenue
        )

        assert (
            fact_summary.units_sold
            == expected.units_sold
        )

        assert (
            facts.filter(F.col("is_deleted")).count()
            == expected.deleted_count
        )

        assert (
            tables["dim_customer"].count()
            == spark.table(
                f"{test_schema}.customers"
            ).count()
        )

        assert (
            tables["dim_product"].count()
            == spark.table(
                f"{test_schema}.products"
            ).count()
        )

        for name in (
            "agg_daily_revenue",
            "agg_monthly_revenue",
            "agg_product_revenue",
            "agg_customer_revenue",
        ):

            summary = tables[name].agg(
                F.sum("total_order_count").alias(
                    "order_count"
                ),
                F.sum("active_order_count").alias(
                    "active_count"
                ),
                F.sum("deleted_order_count").alias(
                    "deleted_count"
                ),
                F.sum("revenue_order_count").alias(
                    "revenue_order_count"
                ),
                F.sum("total_revenue").alias(
                    "total_revenue"
                ),
                F.sum("units_sold").alias(
                    "units_sold"
                ),
            ).first()

            assert summary.order_count == expected.order_count

            assert summary.active_count == (
                expected.order_count
                - expected.deleted_count
            )

            assert summary.deleted_count == expected.deleted_count

            assert (
                summary.revenue_order_count
                == expected.revenue_order_count
            )

            assert summary.total_revenue == expected.total_revenue

            assert summary.units_sold == expected.units_sold

        record_pass("GE02_INDEPENDENT_BUSINESS_RECONCILIATION")

        # ----------------------------------------------------
        # GE03 — Successful execution audit
        # ----------------------------------------------------

        verify_completed_audit(
            first_batch_id,
            expected.order_count,
        )

        record_pass("GE03_COMPLETED_EXECUTION_AUDIT")

        # ----------------------------------------------------
        # GE04 — Unchanged-input replay
        # ----------------------------------------------------

        versions_before_replay = {
            table: get_delta_version(spark, table)
            for table in gold_tables.values()
        }

        audit_count_before = spark.table(run_table).count()

        replay = execute_pipeline()

        assert replay["status"] == "SKIPPED"

        assert replay["batch_id"] == first_batch_id

        assert (
            replay["published_versions"]
            == first_manifest.published_versions
        )

        assert spark.table(publication_table).count() == 1

        assert (
            spark.table(run_table).count()
            == audit_count_before
        )

        # Allow platform maintenance commits such as OPTIMIZE,
        # but reject new business-data commits during replay.

        for table, version in versions_before_replay.items():

            unexpected_commits = (
                spark.sql(f"DESCRIBE HISTORY {table}")
                .filter(
                    (F.col("version") > version)
                    & (F.col("operation") != "OPTIMIZE")
                )
                .limit(1)
                .count()
            )

            assert unexpected_commits == 0, (
                f"Unexpected replay commit: {table}"
            )

        record_pass("GE04_UNCHANGED_INPUT_REPLAY")

        # ----------------------------------------------------
        # Prepare a controlled Silver business change.
        #
        # Cancel one completed order in the isolated dataset.
        # ----------------------------------------------------

        selected_order = (
            spark.table(f"{test_schema}.orders")
            .filter(
                (F.col("order_status") == "COMPLETED")
                & (~F.col("is_deleted"))
                & (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
            )
            .select(
                "order_id",
                "quantity",
                "unit_price",
            )
            .orderBy("order_id")
            .first()
        )

        assert selected_order is not None

        order_id = selected_order.order_id

        removed_revenue = (
            selected_order.quantity
            * selected_order.unit_price
        )

        spark.sql(
            f"""
            UPDATE {test_schema}.orders

            SET order_status = 'CANCELLED'

            WHERE order_id = :order_id
            """,
            args={"order_id": order_id},
        )

        # ----------------------------------------------------
        # GE05 — Changed-input publication
        # ----------------------------------------------------

        second = execute_pipeline()

        assert second["status"] == "PUBLISHED"

        second_batch_id = second["batch_id"]

        assert second_batch_id != first_batch_id

        assert spark.table(publication_table).count() == 2

        second_release = read_release()

        assert second_release["batch_id"] == second_batch_id

        record_pass("GE05_CHANGED_INPUT_PUBLICATION")

        # ----------------------------------------------------
        # GE06 — Revenue adjustment after cancellation
        # ----------------------------------------------------

        second_tables = second_release["tables"]

        expected_revenue = (
            expected.total_revenue
            - removed_revenue
        )

        expected_units = (
            expected.units_sold
            - selected_order.quantity
        )

        updated_facts = second_tables["fact_orders"]

        updated_order = (
            updated_facts
            .filter(F.col("order_id") == order_id)
            .first()
        )

        assert updated_order.order_status == "CANCELLED"
        assert updated_order.revenue_amount == 0
        assert updated_order.units_sold == 0

        assert updated_order.order_amount == removed_revenue

        updated_summary = updated_facts.agg(
            F.count("*").alias("order_count"),
            F.sum("revenue_amount").alias("total_revenue"),
            F.sum("units_sold").alias("units_sold"),
        ).first()

        assert updated_summary.order_count == expected.order_count

        assert updated_summary.total_revenue == expected_revenue

        assert updated_summary.units_sold == expected_units

        for name in (
            "agg_daily_revenue",
            "agg_monthly_revenue",
            "agg_product_revenue",
            "agg_customer_revenue",
        ):

            summary = second_tables[name].agg(
                F.sum("total_revenue").alias("total_revenue"),
                F.sum("units_sold").alias("units_sold"),
                F.sum("revenue_order_count").alias(
                    "revenue_order_count"
                ),
            ).first()

            assert summary.total_revenue == expected_revenue

            assert summary.units_sold == expected_units

            assert summary.revenue_order_count == (
                expected.revenue_order_count - 1
            )

        record_pass("GE06_CANCELLATION_REVENUE_ADJUSTMENT")

        # ----------------------------------------------------
        # GE07 — Previously published snapshot isolation
        # ----------------------------------------------------

        old_order = (
            first_release["tables"]["fact_orders"]
            .filter(F.col("order_id") == order_id)
            .first()
        )

        assert old_order.order_status == "COMPLETED"

        assert old_order.revenue_amount == removed_revenue

        assert old_order.units_sold == selected_order.quantity

        assert (
            old_order._created_at
            == updated_order._created_at
        )

        assert (
            updated_order._updated_at
            > old_order._updated_at
        )

        old_manifest = read_gold_publication(
            spark,
            publication_table,
            first_batch_id,
        )

        assert old_manifest == first_manifest

        record_pass("GE07_PREVIOUS_RELEASE_ISOLATION")

        # ----------------------------------------------------
        # GE08 — Final publication and audit consistency
        # ----------------------------------------------------

        verify_completed_audit(
            second_batch_id,
            expected.order_count,
        )

        assert spark.table(run_table).count() == 2

        assert (
            spark.table(publication_table)
            .filter(F.col("status") != "PUBLISHED")
            .count()
            == 0
        )

        record_pass("GE08_FINAL_PUBLICATION_AUDIT_CONSISTENCY")

        assert len(passed) == 8

        print("\nBUSINESS RECONCILIATION")
        print(f"Order count: {expected.order_count}")
        print(f"Initial revenue: {expected.total_revenue}")
        print(f"Cancelled order: {order_id}")
        print(f"Removed revenue: {removed_revenue}")
        print(f"Final revenue: {expected_revenue}")

        return {
            "total_tests": 8,
            "passed": len(passed),
            "failed": 0,
            "status": "PASS",
        }

    finally:

        spark.sql(
            f"DROP SCHEMA IF EXISTS {test_schema} CASCADE"
        )

        print("Temporary Gold execution resources cleaned up.")

# ============================================================
# Step 48.4.3.2 — Persistent Gold Recovery Tests
#
# Purpose:
# - Validate recovery from partial Gold persistence.
# - Protect original batch identity and timestamps.
# - Validate recovery after successful reconciliation.
# - Repair execution audit after publication.
# - Protect previously published snapshots.
# ============================================================


def run_gold_recovery_tests(spark, catalog: str) -> dict:

    test_schema = (
        f"{catalog}.test_gold_recovery_{uuid4().hex[:10]}"
    )

    publication_table = f"{test_schema}.gold_publications"
    run_table = f"{test_schema}.pipeline_runs"

    model_version = "gold-recovery-v1"

    gold_tables = {
        name: f"{test_schema}.{name}"
        for name in GOLD_TABLE_SCHEMAS
    }

    passed = []

    class InjectedGoldFailure(RuntimeError):
        pass

    class SimulatedInterruption(BaseException):
        pass

    def record_pass(test_name):

        passed.append(test_name)
        print(f"{test_name}: PASS")

    def execute_pipeline(on_checkpoint=None):

        return run_gold_pipeline(
            spark=spark,
            silver=test_schema,
            gold=test_schema,
            audit=test_schema,
            model_version=model_version,
            on_checkpoint=on_checkpoint,
        )

    def read_release():

        return read_published_gold(
            spark,
            publication_table,
            set(gold_tables.values()),
        )

    def capture_gold_versions():

        return {
            table: get_delta_version(spark, table)
            for table in gold_tables.values()
        }

    def assert_no_business_commits(versions):

        for table, version in versions.items():

            unexpected = (
                spark.sql(f"DESCRIBE HISTORY {table}")
                .filter(
                    (F.col("version") > version)
                    & (F.col("operation") != "OPTIMIZE")
                )
                .limit(1)
                .count()
            )

            assert unexpected == 0, (
                f"Unexpected business commit: {table}"
            )

    def inject_failure(point, interruption=False):

        def checkpoint(name):

            if name == point:

                if interruption:
                    raise SimulatedInterruption(point)

                raise InjectedGoldFailure(point)

        try:

            execute_pipeline(
                on_checkpoint=checkpoint
            )

        except (
            InjectedGoldFailure,
            SimulatedInterruption,
        ) as exc:

            assert str(exc) == point

            assert isinstance(
                exc,
                SimulatedInterruption
                if interruption
                else InjectedGoldFailure,
            )

            print(f"Controlled failure: {point}")

        else:

            raise AssertionError(
                f"Expected failure was not triggered: {point}"
            )

    def read_incomplete():

        rows = (
            spark.table(publication_table)
            .filter(F.col("status") != "PUBLISHED")
            .limit(2)
            .collect()
        )

        assert len(rows) == 1

        return rows[0]

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        # ----------------------------------------------------
        # Prepare a small, referentially valid Silver dataset.
        # ----------------------------------------------------

        source_snapshots = {}

        for name in ("customers", "products", "orders"):

            table = f"{catalog}.silver.{name}"

            version = get_delta_version(
                spark,
                table,
            )

            source_snapshots[name] = read_delta_snapshot(
                spark,
                table,
                version,
            )

        selected = (
            source_snapshots["orders"]
            .filter(
                (F.col("order_status") == "COMPLETED")
                & (~F.col("is_deleted"))
                & (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
            )
            .orderBy("order_id")
            .first()
        )

        assert selected is not None

        order_id = selected.order_id
        customer_id = selected.customer_id
        product_id = selected.product_id

        expected_revenue = (
            selected.quantity
            * selected.unit_price
        )

        isolated_sources = {
            "customers": source_snapshots["customers"].filter(
                F.col("customer_id") == customer_id
            ),
            "products": source_snapshots["products"].filter(
                F.col("product_id") == product_id
            ),
            "orders": source_snapshots["orders"].filter(
                F.col("order_id") == order_id
            ),
        }

        for name, df in isolated_sources.items():

            assert df.count() == 1

            df.write.format("delta").mode(
                "error"
            ).saveAsTable(
                f"{test_schema}.{name}"
            )

        # Create isolated Gold and operational tables.

        for name, schema in GOLD_TABLE_SCHEMAS.items():

            spark.createDataFrame(
                [],
                schema,
            ).write.format("delta").mode(
                "error"
            ).saveAsTable(gold_tables[name])

        spark.createDataFrame(
            [],
            GOLD_PUBLICATION_SCHEMA,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(publication_table)

        audit_schema = spark.table(
            f"{catalog}.audit.pipeline_runs"
        ).schema

        spark.createDataFrame(
            [],
            audit_schema,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(run_table)

        # ----------------------------------------------------
        # GR01 — Establish a valid initial publication
        # ----------------------------------------------------

        first = execute_pipeline()

        assert first["status"] == "PUBLISHED"

        first_batch_id = first["batch_id"]

        first_manifest = read_gold_publication(
            spark,
            publication_table,
            first_batch_id,
        )

        first_release = read_release()

        old_fact = (
            first_release["tables"]["fact_orders"]
            .first()
        )

        old_customer = (
            first_release["tables"]["dim_customer"]
            .first()
        )

        assert old_fact.order_id == order_id
        assert old_fact.revenue_amount == expected_revenue

        record_pass("GR01_BASELINE_PUBLICATION")

        # ----------------------------------------------------
        # Prepare controlled Silver changes.
        #
        # Change customer name and cancel the completed order.
        # Both dimension and financial tables must change.
        # ----------------------------------------------------

        new_customer_name = (
            old_customer.customer_name + " - Updated"
        )

        spark.sql(
            f"""
            UPDATE {test_schema}.customers

            SET customer_name = :customer_name

            WHERE customer_id = :customer_id
            """,
            args={
                "customer_name": new_customer_name,
                "customer_id": customer_id,
            },
        )

        spark.sql(
            f"""
            UPDATE {test_schema}.orders

            SET order_status = 'CANCELLED'

            WHERE order_id = :order_id
            """,
            args={"order_id": order_id},
        )

        starting_versions = capture_gold_versions()

        def verify_original_release():

            release = read_release()

            assert (
                release["batch_id"]
                == first_batch_id
            )

            fact = release["tables"]["fact_orders"].first()

            assert fact.order_status == "COMPLETED"
            assert fact.revenue_amount == expected_revenue

        # ----------------------------------------------------
        # GR02 — Failure after durable intent
        # ----------------------------------------------------

        inject_failure("after_intent")

        original_intent = read_incomplete()

        assert original_intent.status == "FAILED"

        recovery_batch_id = original_intent.batch_id

        assert recovery_batch_id != first_batch_id

        assert (
            original_intent.starting_gold_versions
            == starting_versions
        )

        assert_no_business_commits(starting_versions)

        verify_original_release()

        record_pass("GR02_FAILURE_AFTER_INTENT")

        def verify_recovery_intent(expected_status):

            current = read_incomplete()

            assert current.batch_id == recovery_batch_id

            assert current.status == expected_status

            assert (
                current.source_versions
                == original_intent.source_versions
            )

            assert (
                current.starting_gold_versions
                == original_intent.starting_gold_versions
            )

            assert (
                current.prepared_at
                == original_intent.prepared_at
            )

            assert current.published_versions is None

        # ----------------------------------------------------
        # GR03 — Failure after customer dimension MERGE
        # ----------------------------------------------------

        inject_failure("after_merge_dim_customer")

        verify_recovery_intent("FAILED")

        partial_customer = (
            spark.table(gold_tables["dim_customer"])
            .first()
        )

        assert (
            partial_customer.customer_name
            == new_customer_name
        )

        assert (
            partial_customer._created_at
            == old_customer._created_at
        )

        assert (
            partial_customer._updated_at
            > old_customer._updated_at
        )

        assert (
            spark.table(gold_tables["dim_customer"])
            .count()
            == 1
        )

        assert (
            spark.table(gold_tables["fact_orders"])
            .first()
            .order_status
            == "COMPLETED"
        )

        verify_original_release()

        record_pass("GR03_FAILURE_AFTER_DIMENSION")

        # ----------------------------------------------------
        # GR04 — Failure after fact MERGE
        # ----------------------------------------------------

        inject_failure("after_merge_fact_orders")

        verify_recovery_intent("FAILED")

        partial_fact = (
            spark.table(gold_tables["fact_orders"])
            .first()
        )

        assert partial_fact.order_status == "CANCELLED"
        assert partial_fact.revenue_amount == 0
        assert partial_fact.units_sold == 0

        assert (
            partial_fact._created_at
            == old_fact._created_at
        )

        assert (
            partial_fact._updated_at
            > old_fact._updated_at
        )

        assert (
            spark.table(gold_tables["fact_orders"])
            .count()
            == 1
        )

        # Previously applied dimension must remain unchanged.

        assert (
            spark.table(gold_tables["dim_customer"]).first()
            == partial_customer
        )

        verify_original_release()

        record_pass("GR04_FAILURE_AFTER_FACT")

        # ----------------------------------------------------
        # GR05 — Failure between aggregation writes
        # ----------------------------------------------------

        inject_failure("after_merge_agg_daily_revenue")

        verify_recovery_intent("FAILED")

        daily = spark.table(
            gold_tables["agg_daily_revenue"]
        ).first()

        monthly = spark.table(
            gold_tables["agg_monthly_revenue"]
        ).first()

        assert daily.total_revenue == 0

        assert (
            monthly.total_revenue
            == expected_revenue
        )

        assert (
            spark.table(gold_tables["fact_orders"]).first()
            == partial_fact
        )

        verify_original_release()

        record_pass("GR05_FAILURE_BETWEEN_AGGREGATIONS")

        # ----------------------------------------------------
        # GR06 — Simulated interruption after validation
        #
        # BaseException deliberately bypasses the controller's
        # normal Exception handling to preserve VALIDATED.
        # ----------------------------------------------------

        inject_failure(
            "after_validation",
            interruption=True,
        )

        verify_recovery_intent("VALIDATED")

        validated_versions = capture_gold_versions()

        for name in (
            "agg_daily_revenue",
            "agg_monthly_revenue",
            "agg_product_revenue",
            "agg_customer_revenue",
        ):

            row = spark.table(gold_tables[name]).first()

            assert row.total_revenue == 0
            assert row.units_sold == 0
            assert row.total_order_count == 1

        verify_original_release()

        record_pass("GR06_INTERRUPTION_AFTER_VALIDATION")

        # ----------------------------------------------------
        # GR07 — Failure after successful publication
        #
        # Recovery from VALIDATED must not perform MERGE.
        # ----------------------------------------------------

        inject_failure("after_publication")

        published = read_gold_publication(
            spark,
            publication_table,
            recovery_batch_id,
        )

        assert published.status == "PUBLISHED"

        assert published.published_versions is not None

        assert (
            published.prepared_at
            == original_intent.prepared_at
        )

        assert_no_business_commits(validated_versions)

        running = (
            spark.table(run_table)
            .filter(
                (F.col("batch_id") == recovery_batch_id)
                & (F.col("stage") == "GOLD")
                & (F.col("status") == "RUNNING")
            )
            .limit(2)
            .collect()
        )

        assert len(running) == 1

        interrupted_run_id = running[0].run_id

        record_pass("GR07_FAILURE_AFTER_PUBLICATION")

        # ----------------------------------------------------
        # GR08 — Repair publication audit without rebuilding
        # ----------------------------------------------------

        versions_before_repair = capture_gold_versions()

        run_count_before = spark.table(run_table).count()

        replay = execute_pipeline()

        assert replay["status"] == "SKIPPED"

        assert replay["batch_id"] == recovery_batch_id

        assert replay["audit_repair"] is not None

        assert (
            replay["audit_repair"]["recovered_run_audit"]
            is True
        )

        assert (
            replay["audit_repair"]["run_id"]
            == interrupted_run_id
        )

        assert (
            spark.table(run_table).count()
            == run_count_before
        )

        repaired = (
            spark.table(run_table)
            .filter(F.col("run_id") == interrupted_run_id)
            .first()
        )

        assert repaired.status == "COMPLETED"
        assert repaired.completed_at is not None

        # Unavailable execution metrics remain NULL.

        assert repaired.input_count is None
        assert repaired.accepted_count is None

        assert_no_business_commits(versions_before_repair)

        record_pass("GR08_PUBLISHED_AUDIT_REPAIR")

        # ----------------------------------------------------
        # GR09 — Previous release remains unchanged
        # ----------------------------------------------------

        historical_fact = (
            first_release["tables"]["fact_orders"]
            .first()
        )

        historical_customer = (
            first_release["tables"]["dim_customer"]
            .first()
        )

        assert historical_fact == old_fact

        assert historical_customer == old_customer

        assert (
            read_gold_publication(
                spark,
                publication_table,
                first_batch_id,
            )
            == first_manifest
        )

        record_pass("GR09_HISTORICAL_RELEASE_ISOLATION")

        # ----------------------------------------------------
        # GR10 — Final business and audit consistency
        # ----------------------------------------------------

        final_release = read_release()

        assert (
            final_release["batch_id"]
            == recovery_batch_id
        )

        final_tables = final_release["tables"]

        final_fact = final_tables["fact_orders"].first()

        final_customer = (
            final_tables["dim_customer"].first()
        )

        assert final_fact == partial_fact
        assert final_customer == partial_customer

        assert final_fact.order_status == "CANCELLED"
        assert final_fact.revenue_amount == 0

        assert final_tables["fact_orders"].count() == 1

        assert final_tables["dim_customer"].count() == 1

        assert final_tables["dim_product"].count() == 1

        for name in (
            "agg_daily_revenue",
            "agg_monthly_revenue",
            "agg_product_revenue",
            "agg_customer_revenue",
        ):

            assert final_tables[name].count() == 1

            row = final_tables[name].first()

            assert row.total_order_count == 1
            assert row.active_order_count == 1
            assert row.deleted_order_count == 0
            assert row.revenue_order_count == 0
            assert row.total_revenue == 0
            assert row.units_sold == 0
            assert row.average_order_value is None

        assert spark.table(publication_table).count() == 2

        assert (
            spark.table(publication_table)
            .filter(F.col("status") != "PUBLISHED")
            .count()
            == 0
        )

        attempts = spark.table(run_table).filter(
            (F.col("batch_id") == recovery_batch_id)
            & (F.col("stage") == "GOLD")
        )

        assert attempts.count() == 6

        assert (
            attempts.filter(
                F.col("status") == "FAILED"
            ).count()
            == 5
        )

        assert (
            attempts.filter(
                F.col("status") == "COMPLETED"
            ).count()
            == 1
        )

        assert (
            spark.table(run_table)
            .filter(F.col("status") == "RUNNING")
            .count()
            == 0
        )

        record_pass("GR10_FINAL_RECOVERY_CONSISTENCY")

        assert len(passed) == 10

        print("\nRECOVERY RECONCILIATION")
        print(f"Order ID: {order_id}")
        print(f"Original revenue: {expected_revenue}")
        print(f"Recovered revenue: {final_fact.revenue_amount}")
        print("Recovery execution attempts: 6")
        print("Failed attempts: 5")
        print("Completed attempts: 1")
        print("Published releases: 2")
        print("Incomplete publications: 0")

        return {
            "total_tests": 10,
            "passed": len(passed),
            "failed": 0,
            "status": "PASS",
        }

    finally:

        spark.sql(
            f"DROP SCHEMA IF EXISTS {test_schema} CASCADE"
        )

        print("Temporary Gold recovery resources cleaned up.")
# ============================================================
# Step 48.4.3.3 — Negative Gold Recovery Tests
#
# Purpose:
# - Block unexpected target changes.
# - Prevent publication of incorrect financial results.
# - Recover using original pinned Silver inputs.
# - Fail safely when required snapshots are unavailable.
# ============================================================


def run_gold_negative_tests(spark, catalog: str) -> dict:

    test_schema = (
        f"{catalog}.test_gold_negative_{uuid4().hex[:10]}"
    )

    publication_table = f"{test_schema}.gold_publications"
    run_table = f"{test_schema}.pipeline_runs"

    model_version = "gold-negative-v1"

    gold_tables = {
        name: f"{test_schema}.{name}"
        for name in GOLD_TABLE_SCHEMAS
    }

    source_tables = {
        name: f"{test_schema}.{name}"
        for name in ("customers", "products", "orders")
    }

    passed = []

    def record_pass(test_name):

        passed.append(test_name)
        print(f"{test_name}: PASS")

    def execute_pipeline(on_checkpoint=None):

        return run_gold_pipeline(
            spark=spark,
            silver=test_schema,
            gold=test_schema,
            audit=test_schema,
            model_version=model_version,
            on_checkpoint=on_checkpoint,
        )

    def read_release():

        return read_published_gold(
            spark,
            publication_table,
            set(gold_tables.values()),
        )

    def capture_versions(tables):

        return {
            table: get_delta_version(spark, table)
            for table in tables.values()
        }

    def assert_no_business_commits(versions):

        for table, version in versions.items():

            unexpected = (
                spark.sql(f"DESCRIBE HISTORY {table}")
                .filter(
                    (F.col("version") > version)
                    & (F.col("operation") != "OPTIMIZE")
                )
                .limit(1)
                .count()
            )

            assert unexpected == 0, (
                f"Unexpected business commit: {table}"
            )

    def expect_failure(
        expected_terms,
        on_checkpoint=None,
    ):

        try:

            execute_pipeline(
                on_checkpoint=on_checkpoint
            )

        except Exception as exc:

            message = str(exc).lower()

            assert any(
                term.lower() in message
                for term in expected_terms
            ), f"Unexpected exception: {exc}"

            print(
                f"Expected failure: "
                f"{type(exc).__name__}: {str(exc)[:500]}"
            )

        else:

            raise AssertionError(
                "Expected failure did not occur"
            )

    def read_incomplete():

        rows = (
            spark.table(publication_table)
            .filter(F.col("status") != "PUBLISHED")
            .limit(2)
            .collect()
        )

        assert len(rows) == 1

        return rows[0]

    def assert_failed_audit(batch_id):

        failed = (
            spark.table(run_table)
            .filter(
                (F.col("batch_id") == batch_id)
                & (F.col("stage") == "GOLD")
                & (F.col("status") == "FAILED")
                & F.col("error_code").isNotNull()
            )
            .limit(1)
            .count()
        )

        assert failed == 1

    spark.sql(f"CREATE SCHEMA {test_schema}")

    try:

        # ----------------------------------------------------
        # Prepare a small, isolated Silver dataset.
        # ----------------------------------------------------

        source_snapshots = {}

        for name in source_tables:

            table = f"{catalog}.silver.{name}"

            source_snapshots[name] = read_delta_snapshot(
                spark,
                table,
                get_delta_version(spark, table),
            )

        selected = (
            source_snapshots["orders"]
            .filter(
                (F.col("order_status") == "COMPLETED")
                & (~F.col("is_deleted"))
                & (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
            )
            .orderBy("order_id")
            .first()
        )

        assert selected is not None

        isolated_sources = {
            "customers": source_snapshots["customers"].filter(
                F.col("customer_id") == selected.customer_id
            ),
            "products": source_snapshots["products"].filter(
                F.col("product_id") == selected.product_id
            ),
            "orders": source_snapshots["orders"].filter(
                F.col("order_id") == selected.order_id
            ),
        }

        for name, df in isolated_sources.items():

            assert df.count() == 1

            df.write.format("delta").mode(
                "error"
            ).saveAsTable(source_tables[name])

        for name, schema in GOLD_TABLE_SCHEMAS.items():

            spark.createDataFrame(
                [],
                schema,
            ).write.format("delta").mode(
                "error"
            ).saveAsTable(gold_tables[name])

        spark.createDataFrame(
            [],
            GOLD_PUBLICATION_SCHEMA,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(publication_table)

        audit_schema = spark.table(
            f"{catalog}.audit.pipeline_runs"
        ).schema

        spark.createDataFrame(
            [],
            audit_schema,
        ).write.format("delta").mode(
            "error"
        ).saveAsTable(run_table)

        # ----------------------------------------------------
        # GN01 — Establish valid baseline publication
        # ----------------------------------------------------

        baseline = execute_pipeline()

        assert baseline["status"] == "PUBLISHED"

        baseline_id = baseline["batch_id"]

        baseline_release = read_release()

        original_customer = (
            baseline_release["tables"]["dim_customer"]
            .first()
        )

        original_fact = (
            baseline_release["tables"]["fact_orders"]
            .first()
        )

        original_name = original_customer.customer_name

        original_revenue = original_fact.revenue_amount

        assert original_revenue > 0

        record_pass("GN01_BASELINE_PUBLICATION")

        # ----------------------------------------------------
        # Prepare new Silver business state.
        # ----------------------------------------------------

        intended_name = original_name + " - Planned"

        spark.sql(
            f"""
            UPDATE {source_tables["customers"]}
            SET customer_name = :customer_name
            """,
            args={"customer_name": intended_name},
        )

        spark.sql(
            f"""
            UPDATE {source_tables["orders"]}
            SET order_status = 'CANCELLED'
            """
        )

        def fail_after_intent(name):

            if name == "after_intent":

                raise RuntimeError(
                    "CONTROLLED_INTENT_FAILURE"
                )

        expect_failure(
            ("CONTROLLED_INTENT_FAILURE",),
            on_checkpoint=fail_after_intent,
        )

        original_intent = read_incomplete()

        recovery_id = original_intent.batch_id

        assert original_intent.status == "FAILED"

        # ----------------------------------------------------
        # GN02 — Block unexpected Gold target modification
        # ----------------------------------------------------

        unexpected_name = original_name + " - UNPLANNED"

        spark.sql(
            f"""
            UPDATE {gold_tables["dim_customer"]}
            SET customer_name = :customer_name
            """,
            args={"customer_name": unexpected_name},
        )

        versions_before_failure = capture_versions(
            gold_tables
        )

        expect_failure(
            ("conflict", "unexpected", "state"),
        )

        failed = read_incomplete()

        assert failed.batch_id == recovery_id
        assert failed.status == "FAILED"

        assert (
            spark.table(gold_tables["dim_customer"])
            .first()
            .customer_name
            == unexpected_name
        )

        assert_no_business_commits(
            versions_before_failure
        )

        assert read_release()["batch_id"] == baseline_id

        assert_failed_audit(recovery_id)

        record_pass("GN02_UNEXPECTED_TARGET_BLOCKED")

        # Explicitly restore the known starting state.
        # This is test-controlled repair, not automatic recovery.

        spark.sql(
            f"""
            UPDATE {gold_tables["dim_customer"]}
            SET customer_name = :customer_name
            """,
            args={"customer_name": original_name},
        )

        assert (
            spark.table(gold_tables["dim_customer"]).first()
            == original_customer
        )

        # ----------------------------------------------------
        # GN03 — Block publication of incorrect aggregation
        # ----------------------------------------------------

        monthly_table = gold_tables["agg_monthly_revenue"]

        last_gold_table = list(GOLD_TABLE_SCHEMAS)[-1]

        def corrupt_before_validation(name):

            if name == f"after_merge_{last_gold_table}":

                spark.sql(
                    f"""
                    UPDATE {monthly_table}

                    SET total_revenue =
                        CAST(1.00 AS DECIMAL(38, 2))
                    """
                )

        expect_failure(
            ("reconciliation mismatch",),
            on_checkpoint=corrupt_before_validation,
        )

        failed = read_incomplete()

        assert failed.batch_id == recovery_id

        assert failed.status == "FAILED"

        assert failed.published_versions is None

        assert (
            spark.table(monthly_table)
            .first()
            .total_revenue
            == 1
        )

        assert read_release()["batch_id"] == baseline_id

        assert (
            baseline_release["tables"]["fact_orders"]
            .first()
            == original_fact
        )

        record_pass("GN03_INVALID_AGGREGATION_BLOCKED")

        # Restore the known correct intended aggregation.

        spark.sql(
            f"""
            UPDATE {monthly_table}

            SET total_revenue =
                CAST(0.00 AS DECIMAL(38, 2))
            """
        )

        # ----------------------------------------------------
        # GN04 — Recover original inputs despite newer Silver
        # ----------------------------------------------------

        newer_name = original_name + " - Newer Input"

        spark.sql(
            f"""
            UPDATE {source_tables["customers"]}
            SET customer_name = :customer_name
            """,
            args={"customer_name": newer_name},
        )

        current_source_versions = capture_versions(
            source_tables
        )

        assert (
            current_source_versions[
                source_tables["customers"]
            ]
            > original_intent.source_versions[
                source_tables["customers"]
            ]
        )

        recovered = execute_pipeline()

        assert recovered["status"] == "PUBLISHED"

        assert recovered["batch_id"] == recovery_id

        recovered_manifest = read_gold_publication(
            spark,
            publication_table,
            recovery_id,
        )

        assert (
            recovered_manifest.source_versions
            == original_intent.source_versions
        )

        assert (
            recovered_manifest.prepared_at
            == original_intent.prepared_at
        )

        recovered_release = read_release()

        recovered_customer = (
            recovered_release["tables"]["dim_customer"]
            .first()
        )

        assert recovered_customer.customer_name == intended_name

        assert (
            recovered_release["tables"]["fact_orders"]
            .first()
            .revenue_amount
            == 0
        )

        # The next execution may accept the newer Silver input.

        newer = execute_pipeline()

        assert newer["status"] == "PUBLISHED"

        assert newer["batch_id"] != recovery_id

        latest = read_release()

        assert (
            latest["tables"]["dim_customer"]
            .first()
            .customer_name
            == newer_name
        )

        assert (
            recovered_release["tables"]["dim_customer"]
            .first()
            .customer_name
            == intended_name
        )

        record_pass("GN04_ORIGINAL_PINNED_INPUT_RECOVERY")

        # ----------------------------------------------------
        # GN05 — Unavailable required source snapshot
        #
        # Use a deliberately nonexistent Delta version.
        # Do not VACUUM or delete retained Delta files.
        # ----------------------------------------------------

        unavailable_versions = capture_versions(
            source_tables
        )

        unavailable_versions[
            source_tables["orders"]
        ] += 1_000_000

        starting_versions = capture_versions(
            gold_tables
        )

        unavailable_intent = prepare_gold_publication(
            spark=spark,
            publication_table=publication_table,
            model_version=model_version,
            source_versions=unavailable_versions,
            starting_gold_versions=starting_versions,
        )

        previous_published_id = latest["batch_id"]

        expect_failure(
            ("version", "time travel", "snapshot"),
        )

        failed = read_incomplete()

        assert failed.batch_id == unavailable_intent.batch_id

        assert failed.status == "FAILED"

        assert failed.published_versions is None

        assert failed.source_versions == unavailable_versions

        assert_no_business_commits(starting_versions)

        assert (
            read_release()["batch_id"]
            == previous_published_id
        )

        assert_failed_audit(
            unavailable_intent.batch_id
        )

        record_pass("GN05_UNAVAILABLE_SNAPSHOT_BLOCKED")

        # ----------------------------------------------------
        # Final safety verification
        # ----------------------------------------------------

        assert (
            spark.table(publication_table)
            .filter(F.col("status") == "PUBLISHED")
            .count()
            == 3
        )

        assert (
            spark.table(publication_table)
            .filter(F.col("status") == "FAILED")
            .count()
            == 1
        )

        assert (
            spark.table(run_table)
            .filter(F.col("status") == "RUNNING")
            .count()
            == 0
        )

        assert len(passed) == 5

        return {
            "total_tests": 5,
            "passed": len(passed),
            "failed": 0,
            "status": "PASS",
        }

    finally:

        spark.sql(
            f"DROP SCHEMA IF EXISTS {test_schema} CASCADE"
        )

        print("Temporary Gold negative test resources cleaned up.")