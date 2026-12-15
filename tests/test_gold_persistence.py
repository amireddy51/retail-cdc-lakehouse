
# Step 47.2.1 — Gold Target State Preparation Tests
# Purpose: Validate deterministic state preparation and recovery rules.

from uuid import uuid4
from src.gold_persistence import merge_gold_table
from src.gold_quality import assert_records_match

from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.gold_dimensions import build_dim_date
from src.gold_persistence import prepare_gold_state

from src.gold_schemas import (
    GOLD_TABLE_SCHEMAS,
    GOLD_TABLE_KEYS,
)


def run_gold_state_tests(spark):
    """Validate intended Gold states using isolated test fixtures."""

    results = []

    original_time = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    batch_time = datetime(
        2026, 2, 1, tzinfo=timezone.utc
    )

    def check(name, condition):

        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def expect_failure(action, expected_message):

        try:
            action()

        except ValueError as exc:

            if expected_message not in str(exc):
                raise AssertionError(
                    f"Unexpected failure: {exc}"
                ) from exc

            return True

        return False

    def business_schema(table_name):

        return StructType([
            field
            for field in GOLD_TABLE_SCHEMAS[table_name].fields
            if field.name not in (
                "_created_at",
                "_updated_at",
            )
        ])

    def starting_state(df):

        return (
            df
            .withColumn(
                "_created_at",
                F.lit(original_time),
            )
            .withColumn(
                "_updated_at",
                F.lit(original_time),
            )
        )

    def records_by_key(df, key):

        # Collection is limited to isolated test fixtures.

        return {
            row[key]: row
            for row in df.collect()
        }

    print("=" * 60)
    print("GOLD TARGET STATE PREPARATION TESTS")
    print("=" * 60)

    # Customer fixtures.

    customer_schema = business_schema("dim_customer")

    initial_customers = spark.createDataFrame(
        [
            (
                "C001", "Customer One",
                "Dallas", "TX", original_time,
            ),
            (
                "C002", "Customer Two",
                None, None, original_time,
            ),
            (
                "C003", "Customer Three",
                "Irving", "TX", original_time,
            ),
        ],
        schema=customer_schema,
    )

    current_customers = spark.createDataFrame(
        [
            (
                "C001", "Customer One",
                None, "TX", original_time,
            ),
            (
                "C002", "Customer Two",
                None, None, original_time,
            ),
            (
                "C003", "Customer Three",
                "Irving", "TX", original_time,
            ),
            (
                "C004", "Customer Four",
                "Coppell", "TX", original_time,
            ),
        ],
        schema=customer_schema,
    )

    starting_customers = starting_state(
        initial_customers
    )

    intended_customers = prepare_gold_state(
        current_customers,
        starting_customers,
        "dim_customer",
        batch_time,
    )

    customers = records_by_key(
        intended_customers,
        "customer_id",
    )

    initial_customer_lookup = records_by_key(
        starting_customers,
        "customer_id",
    )

    # Test 1 — New customer insertion.

    check(
        "New customer state and batch timestamps",
        len(customers) == 4
        and customers["C004"].customer_name == "Customer Four"
        and customers["C004"]._created_at
            == customers["C004"]._updated_at
        and customers["C004"]._created_at
            != initial_customer_lookup["C001"]._created_at,
    )

    # Test 2 — Changed customer and NULL-safe comparison.

    check(
        "Changed customer state and creation timestamp preservation",
        customers["C001"].city is None
        and customers["C001"]._created_at
            == initial_customer_lookup["C001"]._created_at
        and customers["C001"]._updated_at
            == customers["C004"]._updated_at,
    )

    # Test 3 — Unchanged records remain identical.

    check(
        "Unchanged customer and nullable attribute preservation",
        customers["C002"] == initial_customer_lookup["C002"]
        and customers["C003"] == initial_customer_lookup["C003"],
    )

    # Product fixtures.

    product_schema = business_schema("dim_product")

    initial_products = spark.createDataFrame(
        [
            (
                "P001", "Laptop", "Electronics",
                Decimal("500.00"), True,
            ),
            (
                "P002", "Headphones", "Electronics",
                Decimal("50.00"), True,
            ),
        ],
        schema=product_schema,
    )

    current_products = spark.createDataFrame(
        [
            (
                "P001", "Laptop", "Electronics",
                Decimal("550.00"), False,
            ),
            (
                "P002", "Headphones", "Electronics",
                Decimal("50.00"), True,
            ),
        ],
        schema=product_schema,
    )

    starting_products = starting_state(
        initial_products
    )

    intended_products = prepare_gold_state(
        current_products,
        starting_products,
        "dim_product",
        batch_time,
    )

    products = records_by_key(
        intended_products,
        "product_id",
    )

    initial_product_lookup = records_by_key(
        starting_products,
        "product_id",
    )

    # Test 4 — SCD Type 1 product changes.

    check(
        "Product price change and inactive product retention",
        len(products) == 2
        and products["P001"].current_unit_price
            == Decimal("550.00")
        and not products["P001"].active_flag
        and products["P001"]._created_at
            == initial_product_lookup["P001"]._created_at
        and products["P001"]._updated_at
            == customers["C004"]._updated_at
        and products["P002"]
            == initial_product_lookup["P002"],
    )

    # Fact fixtures.

    fact_schema = business_schema("fact_orders")

    initial_facts = spark.createDataFrame(
        [
            (
                "O001", "C001", "P001",
                20260101, date(2026, 1, 1),
                2, Decimal("400.00"),
                "COMPLETED", False,
                Decimal("800.00"),
                Decimal("800.00"), 2,
            ),
        ],
        schema=fact_schema,
    )

    current_facts = (
        initial_facts
        .withColumn("is_deleted", F.lit(True))
        .withColumn(
            "revenue_amount",
            F.lit(0).cast("decimal(38,2)"),
        )
        .withColumn(
            "units_sold",
            F.lit(0).cast("long"),
        )
    )

    starting_facts = starting_state(initial_facts)

    intended_facts = prepare_gold_state(
        current_facts,
        starting_facts,
        "fact_orders",
        batch_time,
    )

    fact = intended_facts.first()
    original_fact = starting_facts.first()

    # Test 5 — Soft-delete state and historical price.

    check(
        "Fact soft-delete and historical price preservation",
        fact.order_id == "O001"
        and fact.is_deleted
        and fact.order_unit_price == Decimal("400.00")
        and fact.order_amount == Decimal("800.00")
        and fact.revenue_amount == Decimal("0.00")
        and fact.units_sold == 0
        and fact._created_at == original_fact._created_at
        and fact._updated_at == customers["C004"]._updated_at,
    )

    # Test 6 — Deterministic reconstruction from fixed snapshots.

    replayed_customers = prepare_gold_state(
        current_customers,
        starting_customers,
        "dim_customer",
        batch_time,
    )

    check(
        "Deterministic target state reconstruction",
        records_by_key(
            replayed_customers,
            "customer_id",
        ) == customers,
    )

    # Test 7 — Unexpected missing source keys.

    missing_key_cases = [
        (
            current_customers.filter(
                "customer_id != 'C001'"
            ),
            starting_customers,
            "dim_customer",
        ),
        (
            current_products.filter(
                "product_id != 'P001'"
            ),
            starting_products,
            "dim_product",
        ),
        (
            current_facts.limit(0),
            starting_facts,
            "fact_orders",
        ),
    ]

    check(
        "Unexpected missing customer, product and order keys",
        all(
            expect_failure(
                lambda: prepare_gold_state(
                    business,
                    starting,
                    table_name,
                    batch_time,
                ),
                f"Unexpected missing Gold source keys: {table_name}",
            )
            for business, starting, table_name
            in missing_key_cases
        ),
    )

    # Date dimension fixtures.

    old_orders = spark.createDataFrame(
        [(date(2026, 1, 1),)],
        "order_date DATE",
    )

    new_orders = spark.createDataFrame(
        [
            (date(2026, 1, 1),),
            (date(2028, 2, 29),),
        ],
        "order_date DATE",
    )

    starting_dates = build_dim_date(old_orders)
    required_dates = build_dim_date(new_orders)

    intended_dates = prepare_gold_state(
        required_dates,
        starting_dates,
        "dim_date",
        batch_time,
    )

    calendar = records_by_key(
        intended_dates,
        "date_key",
    )

    previous_calendar = records_by_key(
        starting_dates,
        "date_key",
    )

    # Test 8 — Insert-only calendar extension.

    check(
        "Calendar extension and existing date preservation",
        len(calendar) == 731
        and 20280229 in calendar
        and all(
            calendar[key] == row
            for key, row in previous_calendar.items()
        ),
    )

    # Test 9 — Conflicting calendar records.

    conflicting_dates = required_dates.withColumn(
        "is_weekend",
        F.when(
            F.col("date_key") == 20260101,
            ~F.col("is_weekend"),
        ).otherwise(F.col("is_weekend")),
    )

    check(
        "Conflicting existing calendar state rejection",
        expect_failure(
            lambda: prepare_gold_state(
                conflicting_dates,
                starting_dates,
                "dim_date",
                batch_time,
            ),
            "Gold calendar state conflict",
        ),
    )

    # Test 10 — Complete aggregation replacement intent.
    # Validate every reporting grain without writing tables.

    aggregation_keys = {
        "agg_daily_revenue": (
            date(2026, 1, 1),
            date(2026, 1, 2),
        ),
        "agg_monthly_revenue": (
            date(2026, 1, 1),
            date(2026, 2, 1),
        ),
        "agg_product_revenue": (
            "P001", "P002",
        ),
        "agg_customer_revenue": (
            "C001", "C002",
        ),
    }

    aggregation_valid = True

    for table_name, keys in aggregation_keys.items():

        old_key, new_key = keys

        schema = GOLD_TABLE_SCHEMAS[table_name]
        key_column = GOLD_TABLE_KEYS[table_name]

        starting_aggregation = spark.createDataFrame(
            [
                (
                    old_key,
                    1, 1, 0, 1, 2,
                    Decimal("100.00"),
                    Decimal("100.00"),
                ),
            ],
            schema=schema,
        )

        required_aggregation = spark.createDataFrame(
            [
                (
                    new_key,
                    1, 1, 0, 1, 3,
                    Decimal("150.00"),
                    Decimal("150.00"),
                ),
            ],
            schema=schema,
        )

        intended_aggregation = prepare_gold_state(
            required_aggregation,
            starting_aggregation,
            table_name,
            batch_time,
        )

        actual = records_by_key(
            intended_aggregation,
            key_column,
        )

        aggregation_valid = (
            aggregation_valid
            and set(actual) == {new_key}
            and actual[new_key].total_revenue
                == Decimal("150.00")
        )

    check(
        "New and obsolete aggregation group state preparation",
        aggregation_valid,
    )

    # Test 11 — Invalid input protection.

    check(
        "Duplicate source and starting target key rejection",
        expect_failure(
            lambda: prepare_gold_state(
                current_customers.unionByName(
                    current_customers
                ),
                starting_customers,
                "dim_customer",
                batch_time,
            ),
            "Gold business-key integrity violation",
        )
        and expect_failure(
            lambda: prepare_gold_state(
                current_customers,
                starting_customers.unionByName(
                    starting_customers
                ),
                "dim_customer",
                batch_time,
            ),
            "Gold business-key integrity violation",
        ),
    )

    print("\n" + "=" * 60)
    print("GOLD TARGET STATE TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 11")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(
        f"GOLD TARGET STATE TESTS: "
        f"{len(results)}/11 PASS"
    )

    return {
        "total": 11,
        "passed": len(results),
        "failed": 0,
    }

# Step 47.4.1 — Gold Delta MERGE Integration Tests
# Purpose: Validate actual persistence, recovery and replay behavior.


def run_gold_merge_tests(spark, catalog):
    """Execute isolated Gold Delta MERGE integration tests."""

    if catalog != "retail_poc3":
        raise ValueError("Tests restricted to POC-3")

    results = []
    test_schema = f"gold_merge_test_{uuid4().hex[:12]}"
    namespace = f"{catalog}.{test_schema}"
    original_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    batch_time = datetime(2026, 2, 1, tzinfo=timezone.utc)

    def check(name, condition):
        if not condition:
            raise AssertionError(f"{name}: FAIL")
        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def latest_version(table):
        return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])

    def snapshot(table):
        version = latest_version(table)
        return spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")

    def fixture(table_name, records):
        return spark.createDataFrame(records, schema=GOLD_TABLE_SCHEMAS[table_name])

    def create_target(table_name, records):
        table = f"{namespace}.{table_name}"
        schema = GOLD_TABLE_SCHEMAS[table_name]
        columns = ", ".join(
            f"`{field.name}` {field.dataType.simpleString()}"
            + ("" if field.nullable else " NOT NULL")
            for field in schema.fields
        )
        spark.sql(f"CREATE TABLE {table} ({columns}) USING DELTA").collect()
        fixture(table_name, records).write.mode("append").saveAsTable(table)
        return table, snapshot(table)

    def verify_state(table, expected):
        assert_records_match(expected, spark.table(table), table.split(".")[-1])
        return True

    def verify_commits(table, before_version, *, expected_merge=None):
        """Check business commits while allowing physical OPTIMIZE maintenance."""
        history = (
            spark.sql(f"DESCRIBE HISTORY {table}")
            .filter(F.col("version") > before_version)
            .select("version", "operation", "operationMetrics")
            .orderBy("version")
            .collect()
        )

        # Only the observed maintenance operation is permitted.
        business_commits = [row for row in history if row.operation != "OPTIMIZE"]
        expected_operations = [] if expected_merge is None else ["MERGE"]
        actual_operations = [row.operation for row in business_commits]

        if actual_operations != expected_operations:
            raise AssertionError(
                f"{table}: expected operations {expected_operations}, "
                f"observed {actual_operations}"
            )

        if expected_merge is not None:
            metrics = business_commits[0].operationMetrics or {}
            metric_names = (
                "numTargetRowsInserted",
                "numTargetRowsUpdated",
                "numTargetRowsDeleted",
            )
            actual_metrics = tuple(int(metrics.get(name, -1)) for name in metric_names)

            if actual_metrics != expected_merge:
                raise AssertionError(
                    f"{table}: expected MERGE metrics {expected_merge}, "
                    f"observed {actual_metrics} (inserted, updated, deleted)"
                )

        return True

    def expect_blocked(table, starting, intended, expected_message):
        before_version = latest_version(table)
        before_state = spark.sql(f"SELECT * FROM {table} VERSION AS OF {before_version}")
        try:
            merge_gold_table(spark, table, table.split(".")[-1], starting, intended)
        except ValueError as exc:
            if expected_message not in str(exc):
                raise AssertionError(f"Unexpected failure: {exc}") from exc
            return verify_state(table, before_state) and verify_commits(table, before_version)
        raise AssertionError(f"Expected failure: {expected_message}")

    print("=" * 60)
    print("GOLD DELTA MERGE INTEGRATION TESTS")
    print("=" * 60)
    spark.sql(f"CREATE SCHEMA {namespace}").collect()

    try:
        customer_table, starting_customers = create_target(
            "dim_customer",
            [
                ("C001", "Customer One", "Dallas", "TX", original_time, original_time, original_time),
                ("C002", "Customer Two", None, None, original_time, original_time, original_time),
            ],
        )
        intended_customers = fixture(
            "dim_customer",
            [
                ("C001", "Customer One", None, "TX", original_time, original_time, batch_time),
                ("C002", "Customer Two", None, None, original_time, original_time, original_time),
                ("C003", "Customer Three", "Irving", "TX", batch_time, batch_time, batch_time),
                ("C004", "Customer Four", "Coppell", "TX", batch_time, batch_time, batch_time),
            ],
        )

        # Simulate a mixed recovery state: one insertion already exists.
        intended_customers.filter("customer_id = 'C003'").write.mode("append").saveAsTable(customer_table)
        version_before = latest_version(customer_table)
        result = merge_gold_table(spark, customer_table, "dim_customer", starting_customers, intended_customers)

        # Test 1 — Mixed-state recovery.
        check(
            "Mixed starting and final state recovery",
            result["status"] == "APPLIED"
            and result["planned_changes"] == 3
            and result["already_applied"] == 1
            and result["pending_changes"] == 2
            and result["conflicting_records"] == 0,
        )

        # Test 2 — Actual committed state, timestamps and MERGE metrics.
        check(
            "Customer SCD Type 1 persistence and timestamp integrity",
            verify_state(customer_table, intended_customers)
            and verify_commits(customer_table, version_before, expected_merge=(1, 1, 0)),
        )

        # Test 3 — Exact replay without a new business commit.
        version_before = latest_version(customer_table)
        replay = merge_gold_table(spark, customer_table, "dim_customer", starting_customers, intended_customers)
        check(
            "Completed MERGE replay without additional business commit",
            replay["status"] == "SKIPPED"
            and replay["already_applied"] == 3
            and replay["pending_changes"] == 0
            and verify_state(customer_table, intended_customers)
            and verify_commits(customer_table, version_before),
        )

        # Test 4 — Business record deletion protection.
        current_customers = snapshot(customer_table)
        check(
            "Physical customer deletion protection",
            expect_blocked(customer_table, current_customers, current_customers.filter("customer_id != 'C001'"), "Invalid Gold state transition"),
        )

        # Test 5 — Creation timestamp protection.
        invalid_timestamps = current_customers.withColumn("_created_at", F.lit(batch_time))
        check(
            "Creation timestamp modification protection",
            expect_blocked(customer_table, current_customers, invalid_timestamps, "Invalid Gold state transition"),
        )

        # Test 6 — Unexpected external target changes.
        spark.sql(f"UPDATE {customer_table} SET city = 'Unexpected City' WHERE customer_id = 'C001'").collect()
        check(
            "Unexpected target state blocks recovery",
            expect_blocked(customer_table, starting_customers, intended_customers, "Unexpected Gold target state"),
        )

        date_table, starting_dates = create_target(
            "dim_date",
            [(20260101, date(2026, 1, 1), 2026, 1, 1, "January", "2026-01", 1, 4, "Thursday", False)],
        )
        intended_dates = starting_dates.unionByName(
            fixture("dim_date", [(20260102, date(2026, 1, 2), 2026, 1, 1, "January", "2026-01", 2, 5, "Friday", False)])
        )
        version_before = latest_version(date_table)
        result = merge_gold_table(spark, date_table, "dim_date", starting_dates, intended_dates)

        # Test 7 — Insert-only calendar persistence.
        check(
            "Insert-only calendar persistence",
            result["pending_changes"] == 1
            and verify_state(date_table, intended_dates)
            and verify_commits(date_table, version_before, expected_merge=(1, 0, 0)),
        )

        # Test 8 — Existing calendar record protection.
        current_dates = snapshot(date_table)
        invalid_dates = current_dates.withColumn("is_weekend", F.lit(True))
        check(
            "Existing calendar modification protection",
            expect_blocked(date_table, current_dates, invalid_dates, "Invalid Gold state transition"),
        )

        fact_table, starting_facts = create_target(
            "fact_orders",
            [("O001", "C001", "P001", 20260101, date(2026, 1, 1), 2, Decimal("400.00"), "COMPLETED", False, Decimal("800.00"), Decimal("800.00"), 2, original_time, original_time)],
        )
        intended_facts = (
            starting_facts.withColumn("is_deleted", F.lit(True))
            .withColumn("revenue_amount", F.lit(0).cast("decimal(38,2)"))
            .withColumn("units_sold", F.lit(0).cast("long"))
            .withColumn("_updated_at", F.lit(batch_time))
        )
        version_before = latest_version(fact_table)
        result = merge_gold_table(spark, fact_table, "fact_orders", starting_facts, intended_facts)

        # Test 9 — Fact soft-delete persistence.
        check(
            "Fact soft-delete and historical price persistence",
            result["pending_changes"] == 1
            and verify_state(fact_table, intended_facts)
            and verify_commits(fact_table, version_before, expected_merge=(0, 1, 0)),
        )

        aggregation_table, starting_aggregation = create_target(
            "agg_daily_revenue",
            [
                (date(2026, 1, 1), 1, 1, 0, 1, 2, Decimal("100.00"), Decimal("100.00")),
                (date(2026, 1, 2), 1, 1, 0, 0, 0, Decimal("0.00"), None),
            ],
        )
        intended_aggregation = fixture(
            "agg_daily_revenue",
            [
                (date(2026, 1, 1), 2, 2, 0, 2, 3, Decimal("150.00"), Decimal("75.00")),
                (date(2026, 1, 3), 1, 1, 0, 1, 1, Decimal("50.00"), Decimal("50.00")),
            ],
        )
        version_before = latest_version(aggregation_table)
        result = merge_gold_table(spark, aggregation_table, "agg_daily_revenue", starting_aggregation, intended_aggregation)

        # Test 10 — Atomic insert, update and delete within one table.
        check(
            "Aggregation insertion, update and obsolete group removal",
            result["pending_changes"] == 3
            and verify_state(aggregation_table, intended_aggregation)
            and verify_commits(aggregation_table, version_before, expected_merge=(1, 1, 1)),
        )

        # Test 11 — Aggregation replay protection.
        version_before = latest_version(aggregation_table)
        replay = merge_gold_table(spark, aggregation_table, "agg_daily_revenue", starting_aggregation, intended_aggregation)
        check(
            "Aggregation replay including completed deletion",
            replay["status"] == "SKIPPED"
            and replay["already_applied"] == 3
            and replay["pending_changes"] == 0
            and verify_state(aggregation_table, intended_aggregation)
            and verify_commits(aggregation_table, version_before),
        )

    finally:
        # Cleanup applies only to the uniquely generated test schema.
        spark.sql(f"DROP SCHEMA {namespace} CASCADE").collect()
        print("Isolated test schema cleanup: COMPLETED")

    print("\n" + "=" * 60)
    print("GOLD DELTA MERGE TEST SUMMARY")
    print("=" * 60)
    print("Total tests: 11")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(f"GOLD DELTA MERGE TESTS: {len(results)}/11 PASS")
    return {"total": 11, "passed": len(results), "failed": 0}
