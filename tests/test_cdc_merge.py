# ============================================================
# Step 36.4.5 — Recovery-Safe Delta MERGE Tests
#
# Purpose:
# - Validate persisted recovery intent before MERGE.
# - Verify stale-state and unexpected-state protection.
# - Validate partial recovery, INSERT, UPDATE and soft DELETE.
# - Verify exact replay without additional Delta commits.
# ============================================================

from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_transformations import prepare_silver_records
from src.cdc_intent import prepare_order_intent
from src.cdc_merge import (
    validate_order_intent,
    merge_cdc_orders,
)


def run_cdc_merge_tests(spark, catalog, silver, audit):

    original_time = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    prepared_at = datetime(
        2026, 1, 2, tzinfo=timezone.utc
    )

    batch_id = "test_cdc_merge_001"

    test_schema = (
        f"{catalog}.test_cdc_merge_{uuid4().hex[:12]}"
    )

    target_table = f"{test_schema}.orders"
    intent_table = f"{test_schema}.cdc_batch_intent"

    business_schema = StructType([
        field
        for field in SILVER_ORDER_SCHEMA.fields
        if not field.name.startswith("_")
    ])

    def make_order(
        order_id,
        quantity,
        event_id=None,
        sequence=100,
        timestamp=original_time,
        deleted=False,
    ):

        return {
            "order_id": order_id,
            "customer_id": "C001",
            "product_id": "P001",
            "order_date": date(2026, 1, 1),
            "quantity": quantity,
            "unit_price": Decimal("100.00"),
            "order_status": "COMPLETED",
            "source_updated_at": original_time,
            "is_deleted": deleted,
            "last_event_id": event_id,
            "last_event_sequence": sequence,
            "last_event_timestamp": timestamp,
        }

    # --------------------------------------------------------
    # Prepare starting and final order states
    # --------------------------------------------------------

    starting_business = spark.createDataFrame(
        [
            make_order("ORD001", 2),
            make_order("ORD002", 2),
            make_order("ORD004", 2),
            make_order("ORD005", 2),
        ],
        business_schema,
    )

    current_orders = (
        prepare_silver_records(
            starting_business,
            SILVER_ORDER_SCHEMA,
        )
        .withColumn("_created_at", F.lit(original_time))
        .withColumn("_updated_at", F.lit(original_time))
    )

    final_states = spark.createDataFrame(
        [
            make_order(
                "ORD001", 5, "E01", 101, prepared_at
            ),
            make_order(
                "ORD002", 2, "E02", 102,
                prepared_at, deleted=True
            ),
            make_order(
                "ORD003", 8, "E03", 103, prepared_at
            ),
            make_order(
                "ORD004", 9, "E04", 104, prepared_at
            ),
        ],
        business_schema,
    )

    order_intent = prepare_order_intent(
        final_states,
        current_orders,
        prepared_at,
    )

    def table_version():

        return spark.sql(
            f"DESCRIBE HISTORY {target_table} LIMIT 1"
        ).first()["version"]

    def execute_merge():

        return merge_cdc_orders(
            spark=spark,
            intent_table=intent_table,
            target_table=target_table,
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

        spark.sql(f"""
            CREATE TABLE {target_table}
            LIKE {silver}.orders
        """)

        spark.sql(f"""
            CREATE TABLE {intent_table}
            LIKE {audit}.cdc_batch_intent
        """)

        # Simulate a partially applied recovery batch.
        # ORD004 already matches the intended final state.

        seeded_orders = current_orders.filter(
            F.col("order_id") != "ORD004"
        ).unionByName(
            order_intent.filter(
                F.col("record_key") == "ORD004"
            ).select("final_order_state.*")
        )

        seeded_orders.write.mode("append").saveAsTable(
            target_table
        )

        # Create isolated recovery intent fixture.

        header = spark.createDataFrame(
            [("HEADER", "HEADER", "PREPARED")],
            "record_type string, record_key string, status string",
        )

        intent = (
            spark.table(intent_table).limit(0)
            .unionByName(
                header,
                allowMissingColumns=True,
            )
            .unionByName(
                order_intent,
                allowMissingColumns=True,
            )
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("created_at", F.lit(prepared_at))
            .withColumn("updated_at", F.lit(prepared_at))
            .select(*spark.table(intent_table).columns)
        )

        intent.write.mode("append").saveAsTable(
            intent_table
        )

        # ----------------------------------------------------
        # Test 1 — Lifecycle status protection
        # ----------------------------------------------------

        initial_version = table_version()

        expect_failure(
            execute_merge,
            RuntimeError,
            "CDC batch must be in APPLYING status",
        )

        assert table_version() == initial_version

        print("Lifecycle status protection: PASS")

        spark.sql(f"""
            UPDATE {intent_table}
            SET status = 'APPLYING'
            WHERE batch_id = '{batch_id}'
              AND record_type = 'HEADER'
        """)

        # ----------------------------------------------------
        # Test 2 — Duplicate intent keys
        # ----------------------------------------------------

        invalid_duplicates = order_intent.unionByName(
            order_intent.filter(
                F.col("record_key") == "ORD001"
            )
        )

        expect_failure(
            lambda: validate_order_intent(
                invalid_duplicates
            ),
            ValueError,
            "Business-key integrity violation",
        )

        print("Duplicate intent key protection: PASS")

        # ----------------------------------------------------
        # Test 3 — Stale intended order state
        # ----------------------------------------------------

        invalid_ordering = (
            order_intent.filter(
                F.col("record_key") == "ORD001"
            )
            .withColumn(
                "final_order_state",
                F.col("final_order_state")
                .withField(
                    "last_event_sequence",
                    F.col(
                        "starting_order_state.last_event_sequence"
                    ),
                )
                .withField(
                    "last_event_timestamp",
                    F.col(
                        "starting_order_state.last_event_timestamp"
                    ),
                ),
            )
        )

        expect_failure(
            lambda: validate_order_intent(
                invalid_ordering
            ),
            ValueError,
            "Invalid persisted CDC order intent",
        )

        print("Stale intent protection: PASS")

        # ----------------------------------------------------
        # Test 4 — Unexpected target state
        # ----------------------------------------------------

        spark.sql(f"""
            UPDATE {target_table}
            SET quantity = 99
            WHERE order_id = 'ORD001'
        """)

        conflict_version = table_version()

        expect_failure(
            execute_merge,
            RuntimeError,
            "Unexpected Silver target state",
        )

        assert table_version() == conflict_version

        assert spark.table(target_table).filter(
            F.col("order_id") == "ORD003"
        ).count() == 0

        print("Unexpected target state protection: PASS")

        # Restore the isolated test fixture.

        spark.sql(f"""
            UPDATE {target_table}
            SET quantity = 2
            WHERE order_id = 'ORD001'
        """)

        # ----------------------------------------------------
        # Test 5 — Recover a partially applied batch
        # ----------------------------------------------------

        before_version = table_version()

        result = execute_merge()

        assert result == {
            "planned_orders": 4,
            "already_applied_before_merge": 1,
            "orders_requiring_merge": 3,
            "verified_orders": 4,
        }, result

        assert table_version() == before_version + 1

        print("Partial batch recovery: PASS")

        # ----------------------------------------------------
        # Test 6 — Complete final state reconciliation
        # ----------------------------------------------------

        expected = order_intent.select(
            "final_order_state.*"
        ).unionByName(
            current_orders.filter(
                F.col("order_id") == "ORD005"
            )
        )

        columns = SILVER_ORDER_SCHEMA.fieldNames()

        expected_rows = {
            row["order_id"]: row.asDict()
            for row in expected.select(*columns).collect()
        }

        actual_rows = {
            row["order_id"]: row.asDict()
            for row in spark.table(target_table)
            .select(*columns).collect()
        }

        assert actual_rows == expected_rows

        assert len(actual_rows) == 5

        assert actual_rows["ORD001"]["quantity"] == 5
        assert actual_rows["ORD002"]["is_deleted"] is True
        assert actual_rows["ORD003"]["quantity"] == 8
        assert actual_rows["ORD004"]["quantity"] == 9
        assert actual_rows["ORD005"]["quantity"] == 2

        print("Final Silver state reconciliation: PASS")

        # ----------------------------------------------------
        # Test 7 — Creation timestamp preservation
        # ----------------------------------------------------

        for order_id in ("ORD001", "ORD002", "ORD004"):

            assert actual_rows[order_id][
                "_created_at"
            ].replace(
                tzinfo=timezone.utc
            ) == original_time

        assert actual_rows["ORD003"][
            "_created_at"
        ].replace(
            tzinfo=timezone.utc
        ) == prepared_at

        print("Creation timestamp preservation: PASS")

        # ----------------------------------------------------
        # Test 8 — Exact replay without a new Delta commit
        # ----------------------------------------------------

        committed_version = table_version()

        replay = execute_merge()

        assert replay == {
            "planned_orders": 4,
            "already_applied_before_merge": 4,
            "orders_requiring_merge": 0,
            "verified_orders": 4,
        }, replay

        assert table_version() == committed_version

        replay_rows = {
            row["order_id"]: row.asDict()
            for row in spark.table(target_table)
            .select(*columns).collect()
        }

        assert replay_rows == actual_rows

        print("Exact replay and Delta version preservation: PASS")

        print(f"Initial recovery result: {result}")
        print(f"Replay result: {replay}")

        print("CDC DELTA MERGE TESTS: 8/8 PASS")

    finally:

        spark.sql(
            f"DROP SCHEMA {test_schema} CASCADE"
        )

        assert not spark.catalog.databaseExists(
            test_schema
        )

        print("Isolated test resource cleanup: PASS")