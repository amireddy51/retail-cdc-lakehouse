# Step 44.2.1 — Gold Order Fact Tests
# Purpose: Validate fact grain, revenue rules and financial precision.

from datetime import date
from decimal import Decimal

from src.gold_facts import build_fact_orders
from src.gold_schemas import FACT_ORDERS_SCHEMA


def run_gold_fact_tests(spark):
    """Execute isolated order fact transformation tests."""

    results = []

    def check(name, condition):
        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    # Explicit source schema for required Silver attributes.

    source_schema = """
        order_id STRING,
        customer_id STRING,
        product_id STRING,
        order_date DATE,
        quantity INT,
        unit_price DECIMAL(18,2),
        order_status STRING,
        is_deleted BOOLEAN
    """

    # Isolated fixtures covering business and precision scenarios.

    orders = spark.createDataFrame(
        [
            (
                "O001", "C001", "P001",
                date(2026, 1, 1),
                2, Decimal("100.00"),
                "COMPLETED", False,
            ),
            (
                "O002", "C001", "P002",
                date(2026, 1, 2),
                3, Decimal("50.00"),
                "CANCELLED", False,
            ),
            (
                "O003", "C002", "P001",
                date(2026, 1, 3),
                1, Decimal("200.00"),
                "PLACED", False,
            ),
            (
                "O004", "C002", "P002",
                date(2026, 1, 4),
                2, Decimal("75.00"),
                "SHIPPED", False,
            ),
            (
                "O005", "C003", "P001",
                date(2026, 1, 5),
                4, Decimal("100.00"),
                "COMPLETED", True,
            ),
            (
                "O006", "C003", "P003",
                date(2026, 2, 1),
                3, Decimal("0.10"),
                "COMPLETED", False,
            ),
            (
                "O007", "C004", "P004",
                date(2026, 2, 2),
                3, Decimal("9999999999999999.99"),
                "COMPLETED", False,
            ),
            (
                "O008", "C004", "P005",
                date(2026, 2, 3),
                2147483647, Decimal("0.01"),
                "COMPLETED", False,
            ),
            (
                "O009", "C005", "P001",
                date(2026, 2, 4),
                2, Decimal("25.50"),
                "CANCELLED", True,
            ),
            (
                "O010", "C005", "P002",
                date(2028, 2, 29),
                1, Decimal("10.25"),
                "COMPLETED", False,
            ),
        ],
        schema=source_schema,
    )

    fact = build_fact_orders(orders)

    # Collection is restricted to ten fixed test records.

    actual = fact.orderBy("order_id").collect()

    lookup = {
        row.order_id: row
        for row in actual
    }

    source_lookup = {
        row.order_id: row
        for row in orders.collect()
    }

    # Independent expected financial results.
    # Values are explicitly defined, not derived using production logic.

    expected_measures = {
        "O001": (
            Decimal("200.00"), Decimal("200.00"), 2
        ),
        "O002": (
            Decimal("150.00"), Decimal("0.00"), 0
        ),
        "O003": (
            Decimal("200.00"), Decimal("0.00"), 0
        ),
        "O004": (
            Decimal("150.00"), Decimal("0.00"), 0
        ),
        "O005": (
            Decimal("400.00"), Decimal("0.00"), 0
        ),
        "O006": (
            Decimal("0.30"), Decimal("0.30"), 3
        ),
        "O007": (
            Decimal("29999999999999999.97"),
            Decimal("29999999999999999.97"),
            3,
        ),
        "O008": (
            Decimal("21474836.47"),
            Decimal("21474836.47"),
            2147483647,
        ),
        "O009": (
            Decimal("51.00"), Decimal("0.00"), 0
        ),
        "O010": (
            Decimal("10.25"), Decimal("10.25"), 1
        ),
    }

    print("=" * 60)
    print("GOLD ORDER FACT TRANSFORMATION TESTS")
    print("=" * 60)

    # Test 1 — Business schema contract.

    expected_schema = [
        (field.name, field.dataType.simpleString())
        for field in FACT_ORDERS_SCHEMA.fields
        if not field.name.startswith("_")
    ]

    actual_schema = [
        (field.name, field.dataType.simpleString())
        for field in fact.schema.fields
    ]

    check(
        "Order fact business schema contract",
        actual_schema == expected_schema,
    )

    # Test 2 — Fact grain and record preservation.

    check(
        "Order fact grain and record preservation",
        len(actual) == 10
        and len(lookup) == 10
        and set(lookup) == set(source_lookup),
    )

    # Test 3 — Source business attribute preservation.

    check(
        "Source business attribute preservation",
        all(
            (
                row.customer_id,
                row.product_id,
                row.order_date,
                row.quantity,
                row.order_unit_price,
                row.order_status,
                row.is_deleted,
            )
            == (
                source_lookup[row.order_id].customer_id,
                source_lookup[row.order_id].product_id,
                source_lookup[row.order_id].order_date,
                source_lookup[row.order_id].quantity,
                source_lookup[row.order_id].unit_price,
                source_lookup[row.order_id].order_status,
                source_lookup[row.order_id].is_deleted,
            )
            for row in actual
        ),
    )

    # Test 4 — Date-key correctness.

    check(
        "Date-key generation including leap-day orders",
        all(
            row.date_key
            == int(row.order_date.strftime("%Y%m%d"))
            for row in actual
        )
        and lookup["O010"].date_key == 20280229,
    )

    # Test 5 — Independent financial reconciliation.

    check(
        "Independent financial measure reconciliation",
        all(
            (
                row.order_amount,
                row.revenue_amount,
                row.units_sold,
            ) == expected_measures[row.order_id]
            for row in actual
        ),
    )

    # Test 6 — Revenue eligibility.

    check(
        "Completed and active order revenue eligibility",
        {
            row.order_id
            for row in actual
            if row.revenue_amount > 0
        } == {
            "O001", "O006", "O007", "O008", "O010"
        },
    )

    # Test 7 — Soft-delete financial behavior.

    check(
        "Soft-deleted order preservation and zero revenue",
        all(
            row.is_deleted
            and row.order_amount > 0
            and row.revenue_amount == Decimal("0.00")
            and row.units_sold == 0
            for row in [
                lookup["O005"],
                lookup["O009"],
            ]
        ),
    )

    # Test 8 — Decimal and quantity boundaries.

    check(
        "Decimal precision and large quantity handling",
        lookup["O006"].order_amount == Decimal("0.30")
        and lookup["O007"].order_amount
            == Decimal("29999999999999999.97")
        and lookup["O008"].order_amount
            == Decimal("21474836.47")
        and lookup["O008"].units_sold == 2147483647,
    )

    # Test 9 — Duplicate observations remain visible.

    check(
        "Duplicate order occurrence preservation",
        build_fact_orders(
            orders.unionByName(orders)
        ).count() == 20,
    )

    # Test 10 — Empty input.

    check(
        "Empty order input handling",
        build_fact_orders(orders.limit(0)).count() == 0,
    )

    print("\n" + "=" * 60)
    print("GOLD ORDER FACT TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 10")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(
        f"GOLD ORDER FACT TESTS: "
        f"{len(results)}/10 PASS"
    )

    return {
        "total": 10,
        "passed": len(results),
        "failed": 0,
    }