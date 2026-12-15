# Step 46.3.1 — Gold Quality and Reconciliation Tests
# Purpose: Verify that invalid analytical outputs block publication.

from datetime import date, datetime, timezone
from decimal import Decimal

from pyspark.sql import functions as F

from src.gold_dimensions import (
    build_dim_customer,
    build_dim_product,
    build_dim_date,
)
from src.gold_facts import build_fact_orders
from src.gold_aggregations import build_revenue_aggregations

from src.gold_quality import (
    validate_gold_table,
    validate_gold_references,
    assert_records_match,
    validate_gold_reconciliation,
)


def run_gold_quality_tests(spark):
    """Execute isolated Gold quality and reconciliation tests."""

    results = []

    def check(name, action):
        action()
        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def expect_failure(action, expected_message):

        try:
            action()

        except ValueError as exc:

            if expected_message not in str(exc):
                raise AssertionError(
                    f"Unexpected validation failure: {exc}"
                ) from exc

            return

        raise AssertionError(
            f"Expected validation failure: {expected_message}"
        )

    timestamp = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    # Isolated Silver fixtures.

    customers = spark.createDataFrame(
        [
            (
                "C001", "Customer One",
                "Dallas", "TX", timestamp,
            ),
            (
                "C002", "Customer Two",
                None, None, timestamp,
            ),
        ],
        schema="""
            customer_id STRING,
            customer_name STRING,
            city STRING,
            state STRING,
            created_at TIMESTAMP
        """,
    )

    products = spark.createDataFrame(
        [
            (
                "P001", "Laptop", "Electronics",
                Decimal("500.00"), True,
            ),
            (
                "P002", "Headphones", "Electronics",
                Decimal("50.00"), False,
            ),
        ],
        schema="""
            product_id STRING,
            product_name STRING,
            category STRING,
            unit_price DECIMAL(18,2),
            active_flag BOOLEAN
        """,
    )

    orders = spark.createDataFrame(
        [
            (
                "O001", "C001", "P001",
                date(2026, 1, 1),
                2, Decimal("400.00"),
                "COMPLETED", False,
            ),
            (
                "O002", "C002", "P002",
                date(2026, 1, 2),
                3, Decimal("40.00"),
                "COMPLETED", True,
            ),
        ],
        schema="""
            order_id STRING,
            customer_id STRING,
            product_id STRING,
            order_date DATE,
            quantity INT,
            unit_price DECIMAL(18,2),
            order_status STRING,
            is_deleted BOOLEAN
        """,
    )

    def with_audit_timestamps(df):
        return (
            df
            .withColumn(
                "_created_at",
                F.lit(timestamp),
            )
            .withColumn(
                "_updated_at",
                F.lit(timestamp),
            )
        )

    # Include an existing calendar year that is not
    # represented by the current Silver orders.

    previous_orders = spark.createDataFrame(
        [(date(2025, 1, 1),)],
        schema="order_date DATE",
    )

    starting_dates = build_dim_date(previous_orders)

    customer_dim = with_audit_timestamps(
        build_dim_customer(customers)
    )

    product_dim = with_audit_timestamps(
        build_dim_product(products)
    )

    date_dim = starting_dates.unionByName(
        build_dim_date(orders)
    )

    facts = with_audit_timestamps(
        build_fact_orders(orders)
    )

    aggregations = build_revenue_aggregations(facts)

    gold_tables = {
        "dim_customer": customer_dim,
        "dim_product": product_dim,
        "dim_date": date_dim,
        "fact_orders": facts,
        **aggregations,
    }

    print("=" * 60)
    print("GOLD QUALITY AND RECONCILIATION TESTS")
    print("=" * 60)

    # Test 1 — Complete valid analytical state.

    check(
        "Complete Gold reconciliation",
        lambda: validate_gold_reconciliation(
            customers,
            products,
            orders,
            starting_dates,
            gold_tables,
        ),
    )

    # Test 2 — Incomplete Gold inventory.

    incomplete_tables = {
        name: df
        for name, df in gold_tables.items()
        if name != "agg_daily_revenue"
    }

    check(
        "Incomplete Gold inventory rejection",
        lambda: expect_failure(
            lambda: validate_gold_reconciliation(
                customers,
                products,
                orders,
                starting_dates,
                incomplete_tables,
            ),
            "Gold table inventory mismatch",
        ),
    )

    # Test 3 — Unexpected schema.

    check(
        "Schema contract violation rejection",
        lambda: expect_failure(
            lambda: validate_gold_table(
                customer_dim.drop("customer_name"),
                "dim_customer",
            ),
            "Gold schema contract violation",
        ),
    )

    # Test 4 — Duplicate business key.

    check(
        "Duplicate logical-key rejection",
        lambda: expect_failure(
            lambda: validate_gold_table(
                customer_dim.unionByName(customer_dim),
                "dim_customer",
            ),
            "Gold business-key integrity violation",
        ),
    )

    # Test 5 — NULL business key.

    null_key = customer_dim.withColumn(
        "customer_id",
        F.lit(None).cast("string"),
    )

    check(
        "NULL logical-key rejection",
        lambda: expect_failure(
            lambda: validate_gold_table(
                null_key,
                "dim_customer",
            ),
            "Gold business-key integrity violation",
        ),
    )

    # Test 6 — NULL mandatory business attribute.

    invalid_customer = customer_dim.withColumn(
        "customer_name",
        F.lit(None).cast("string"),
    )

    check(
        "Mandatory-field violation rejection",
        lambda: expect_failure(
            lambda: validate_gold_table(
                invalid_customer,
                "dim_customer",
            ),
            "Gold mandatory-field violation",
        ),
    )

    # Test 7 — Missing customer reference.

    check(
        "Missing customer reference rejection",
        lambda: expect_failure(
            lambda: validate_gold_references(
                facts,
                customer_dim.filter(
                    F.col("customer_id") != "C001"
                ),
                product_dim,
                date_dim,
            ),
            "Gold referential integrity violation: customer",
        ),
    )

    # Test 8 — Missing product reference.

    check(
        "Missing product reference rejection",
        lambda: expect_failure(
            lambda: validate_gold_references(
                facts,
                customer_dim,
                product_dim.filter(
                    F.col("product_id") != "P001"
                ),
                date_dim,
            ),
            "Gold referential integrity violation: product",
        ),
    )

    # Test 9 — Inconsistent fact date key.

    invalid_date_fact = facts.withColumn(
        "date_key",
        F.lit(20260103),
    )

    check(
        "Inconsistent date reference rejection",
        lambda: expect_failure(
            lambda: validate_gold_references(
                invalid_date_fact,
                customer_dim,
                product_dim,
                date_dim,
            ),
            "Gold referential integrity violation: date",
        ),
    )

    # Test 10 — Incorrect recognized revenue.

    invalid_revenue_fact = facts.withColumn(
        "revenue_amount",
        F.lit(0).cast("decimal(38,2)"),
    )

    check(
        "Incorrect fact revenue rejection",
        lambda: expect_failure(
            lambda: assert_records_match(
                facts,
                invalid_revenue_fact,
                "fact_orders",
            ),
            "Gold reconciliation mismatch: fact_orders",
        ),
    )

    # Test 11 — Incorrect aggregation with unchanged row count.

    daily_revenue = aggregations["agg_daily_revenue"]

    invalid_aggregation = daily_revenue.withColumn(
        "total_revenue",
        F.lit(0).cast("decimal(38,2)"),
    )

    check(
        "Incorrect aggregation measure rejection",
        lambda: expect_failure(
            lambda: assert_records_match(
                daily_revenue,
                invalid_aggregation,
                "agg_daily_revenue",
            ),
            "Gold reconciliation mismatch: agg_daily_revenue",
        ),
    )

    # Test 12 — Missing aggregation group.

    check(
        "Missing aggregation group rejection",
        lambda: expect_failure(
            lambda: assert_records_match(
                daily_revenue,
                daily_revenue.filter(
                    F.col("order_date")
                    != F.lit(date(2026, 1, 1))
                ),
                "agg_daily_revenue",
            ),
            "Gold reconciliation mismatch: agg_daily_revenue",
        ),
    )

    # Test 13 — Obsolete aggregation group.

    obsolete_group = (
        daily_revenue
        .filter(
            F.col("order_date")
            == F.lit(date(2026, 1, 1))
        )
        .withColumn(
            "order_date",
            F.lit(date(2025, 12, 31)),
        )
    )

    check(
        "Obsolete aggregation group rejection",
        lambda: expect_failure(
            lambda: assert_records_match(
                daily_revenue,
                daily_revenue.unionByName(obsolete_group),
                "agg_daily_revenue",
            ),
            "Gold reconciliation mismatch: agg_daily_revenue",
        ),
    )

    # Test 14 — Duplicate record reconciliation.

    check(
        "Duplicate record reconciliation protection",
        lambda: expect_failure(
            lambda: assert_records_match(
                facts,
                facts.unionByName(facts),
                "fact_orders",
            ),
            "Gold reconciliation mismatch: fact_orders",
        ),
    )

    print("\n" + "=" * 60)
    print("GOLD QUALITY TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 14")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(f"GOLD QUALITY TESTS: {len(results)}/14 PASS")

    return {
        "total": 14,
        "passed": len(results),
        "failed": 0,
    }