# Step 45.2.1 — Gold Revenue Aggregation Tests
# Purpose: Validate reporting grains, financial accuracy and overflow protection.

from collections import defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP, localcontext

from src.gold_aggregations import (
    aggregate_revenue,
    build_revenue_aggregations,
    calculate_average_order_value,
)

from src.gold_schemas import GOLD_TABLE_SCHEMAS


def run_gold_aggregation_tests(spark):
    """Execute isolated Gold revenue aggregation tests."""

    results = []

    def check(name, condition):
        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def expect_failure(action, expected_message):
        """Confirm that processing fails for the expected reason."""

        try:
            action()

        except Exception as exc:

            if expected_message not in str(exc):
                raise AssertionError(
                    f"Unexpected failure: {exc}"
                ) from exc

            return True

        return False

    # Explicit input contract for aggregation testing.

    source_schema = """
        order_id STRING,
        customer_id STRING,
        product_id STRING,
        order_date DATE,
        order_status STRING,
        is_deleted BOOLEAN,
        units_sold BIGINT,
        revenue_amount DECIMAL(38,2)
    """

    # Isolated fact fixtures.
    # Include multiple grains, zero-revenue groups,
    # deleted orders and financial boundary scenarios.

    records = [
        (
            "O001", "C001", "P001",
            date(2026, 1, 1),
            "COMPLETED", False,
            2, Decimal("200.00"),
        ),
        (
            "O002", "C001", "P002",
            date(2026, 1, 1),
            "COMPLETED", False,
            3, Decimal("150.00"),
        ),
        (
            "O003", "C002", "P001",
            date(2026, 1, 1),
            "CANCELLED", False,
            0, Decimal("0.00"),
        ),
        (
            "O004", "C002", "P001",
            date(2026, 1, 2),
            "COMPLETED", True,
            0, Decimal("0.00"),
        ),
        (
            "O005", "C003", "P003",
            date(2026, 1, 2),
            "PLACED", False,
            0, Decimal("0.00"),
        ),
        (
            "O006", "C001", "P001",
            date(2026, 2, 1),
            "COMPLETED", False,
            1, Decimal("0.01"),
        ),
        (
            "O007", "C001", "P001",
            date(2026, 2, 1),
            "COMPLETED", False,
            1, Decimal("0.02"),
        ),
        (
            "O008", "C003", "P003",
            date(2026, 2, 2),
            "SHIPPED", False,
            0, Decimal("0.00"),
        ),
        (
            "O009", "C004", "P004",
            date(2028, 2, 29),
            "COMPLETED", False,
            3, Decimal("29999999999999999.97"),
        ),
        (
            "O010", "C004", "P004",
            date(2028, 2, 29),
            "COMPLETED", False,
            1, Decimal("0.01"),
        ),
        (
            "O011", "C005", "P005",
            date(2028, 3, 1),
            "COMPLETED", False,
            2147483647, Decimal("21474836.47"),
        ),
    ]

    facts = spark.createDataFrame(
        records,
        schema=source_schema,
    )

    aggregations = build_revenue_aggregations(facts)

    # Collect only the bounded synthetic test outputs.

    actual = {
        table_name: {
            row[0]: tuple(row)[1:]
            for row in dataframe.collect()
        }
        for table_name, dataframe in aggregations.items()
    }

    # Independent reference implementation.
    # Python Decimal arithmetic is used only for test expectations.

    def expected_aggregation(key_function):

        grouped = defaultdict(list)

        for record in records:
            grouped[key_function(record)].append(record)

        expected = {}

        with localcontext() as context:

            context.prec = 80

            for key, group in grouped.items():

                total = len(group)

                active = sum(
                    not record[5]
                    for record in group
                )

                deleted = sum(
                    record[5]
                    for record in group
                )

                eligible = sum(
                    record[4] == "COMPLETED"
                    and not record[5]
                    for record in group
                )

                units = sum(
                    record[6]
                    for record in group
                )

                revenue = sum(
                    (record[7] for record in group),
                    Decimal("0.00"),
                )

                average = (
                    (revenue / Decimal(eligible)).quantize(
                        Decimal("0.01"),
                        rounding=ROUND_HALF_UP,
                    )
                    if eligible > 0
                    else None
                )

                expected[key] = (
                    total,
                    active,
                    deleted,
                    eligible,
                    units,
                    revenue,
                    average,
                )

        return expected

    expected = {
        "agg_daily_revenue": expected_aggregation(
            lambda record: record[3]
        ),
        "agg_monthly_revenue": expected_aggregation(
            lambda record: record[3].replace(day=1)
        ),
        "agg_product_revenue": expected_aggregation(
            lambda record: record[2]
        ),
        "agg_customer_revenue": expected_aggregation(
            lambda record: record[1]
        ),
    }

    print("=" * 60)
    print("GOLD REVENUE AGGREGATION TESTS")
    print("=" * 60)

    # Test 1 — All four schema contracts.

    def schema_signature(schema):
        return [
            (field.name, field.dataType.simpleString())
            for field in schema.fields
        ]

    check(
        "Revenue aggregation schema contracts",
        set(aggregations) == set(expected)
        and all(
            schema_signature(dataframe.schema)
            == schema_signature(
                GOLD_TABLE_SCHEMAS[table_name]
            )
            for table_name, dataframe in aggregations.items()
        ),
    )

    # Tests 2–5 — Independent group-level reconciliation.

    check(
        "Daily revenue reconciliation",
        actual["agg_daily_revenue"]
        == expected["agg_daily_revenue"],
    )

    check(
        "Monthly revenue reconciliation",
        actual["agg_monthly_revenue"]
        == expected["agg_monthly_revenue"],
    )

    check(
        "Product revenue reconciliation",
        actual["agg_product_revenue"]
        == expected["agg_product_revenue"],
    )

    check(
        "Customer revenue reconciliation",
        actual["agg_customer_revenue"]
        == expected["agg_customer_revenue"],
    )

    # Test 6 — Preserve zero-revenue reporting groups.

    check(
        "Zero-revenue group and NULL average preservation",
        actual["agg_daily_revenue"][date(2026, 1, 2)]
        == (
            2, 1, 1, 0, 0,
            Decimal("0.00"),
            None,
        )
        and actual["agg_product_revenue"]["P003"][6]
        is None
        and actual["agg_customer_revenue"]["C003"][6]
        is None,
    )

    # Test 7 — Exact half-up cent rounding.

    check(
        "Half-up financial rounding",
        actual["agg_daily_revenue"][date(2026, 2, 1)]
        == (
            2, 2, 0, 2, 2,
            Decimal("0.03"),
            Decimal("0.02"),
        ),
    )

    # Test 8 — Cross-grain totals.
    # Average order values must not be summed.

    with localcontext() as context:

        context.prec = 80

        expected_totals = (
            len(records),
            sum(not record[5] for record in records),
            sum(record[5] for record in records),
            sum(
                record[4] == "COMPLETED"
                and not record[5]
                for record in records
            ),
            sum(record[6] for record in records),
            sum(
                (record[7] for record in records),
                Decimal("0.00"),
            ),
        )

        check(
            "Cross-grain financial and order-count reconciliation",
            all(
                tuple(
                    sum(row[index] for row in groups.values())
                    for index in range(6)
                ) == expected_totals
                for groups in actual.values()
            ),
        )

    # Test 9 — Average order value precision boundaries.

    rounding_records = [
        ("below_half", Decimal("2.00"), 2),
        ("exact_half", Decimal("2.01"), 2),
        ("above_half", Decimal("2.02"), 2),
        (
            "double_rounding_boundary",
            Decimal("10049999.99"),
            10000000,
        ),
        (
            "large_revenue",
            Decimal("29999999999999999.97"),
            3,
        ),
        (
            "decimal_boundary",
            Decimal(
                "999999999999999999999999999999999999.99"
            ),
            9223372036854775807,
        ),
        ("zero_eligible", Decimal("0.00"), 0),
    ]

    rounding_input = spark.createDataFrame(
        rounding_records,
        schema="""
            test_case STRING,
            total_revenue DECIMAL(38,2),
            revenue_order_count BIGINT
        """,
    )

    rounding_actual = {
        row.test_case: row.average_order_value
        for row in rounding_input.withColumn(
            "average_order_value",
            calculate_average_order_value(),
        ).collect()
    }

    with localcontext() as context:

        context.prec = 80

        rounding_expected = {
            name: (
                (revenue / Decimal(count)).quantize(
                    Decimal("0.01"),
                    rounding=ROUND_HALF_UP,
                )
                if count > 0
                else None
            )
            for name, revenue, count in rounding_records
        }

    check(
        "Average order value precision and boundary handling",
        rounding_actual == rounding_expected,
    )

    # Test 10 — Empty inputs produce no reporting groups.

    empty_aggregations = build_revenue_aggregations(
        facts.limit(0)
    )

    check(
        "Empty fact input handling",
        all(
            dataframe.count() == 0
            for dataframe in empty_aggregations.values()
        ),
    )

    # Test 11 — BIGINT overflow protection.
    # Artificial boundary fixtures intentionally exceed
    # normal order-level quantity limits.

    units_overflow = spark.createDataFrame(
        [
            (
                "U001", "C001", "P001",
                date(2026, 1, 1),
                "COMPLETED", False,
                9223372036854775807,
                Decimal("1.00"),
            ),
            (
                "U002", "C001", "P001",
                date(2026, 1, 1),
                "COMPLETED", False,
                1,
                Decimal("1.00"),
            ),
        ],
        schema=source_schema,
    )

    check(
        "Units-sold BIGINT overflow protection",
        expect_failure(
            lambda: aggregate_revenue(
                units_overflow,
                "product_id",
            ).select("units_sold").collect(),
            "Gold aggregation units_sold overflow",
        ),
    )

    # Test 12 — DECIMAL(38,2) overflow protection.

    revenue_overflow = spark.createDataFrame(
        [
            (
                "R001", "C001", "P001",
                date(2026, 1, 1),
                "COMPLETED", False,
                1,
                Decimal(
                    "999999999999999999999999999999999999.99"
                ),
            ),
            (
                "R002", "C001", "P001",
                date(2026, 1, 1),
                "COMPLETED", False,
                1,
                Decimal("0.01"),
            ),
        ],
        schema=source_schema,
    )

    check(
        "Total-revenue decimal overflow protection",
        expect_failure(
            lambda: aggregate_revenue(
                revenue_overflow,
                "product_id",
            ).select("total_revenue").collect(),
            "Gold aggregation total_revenue overflow",
        ),
    )

    print("\n" + "=" * 60)
    print("GOLD REVENUE AGGREGATION TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 12")
    print(f"Passed: {len(results)}")
    print("Failed: 0")

    print(
        f"GOLD REVENUE AGGREGATION TESTS: "
        f"{len(results)}/12 PASS"
    )

    return {
        "total": 12,
        "passed": len(results),
        "failed": 0,
    }