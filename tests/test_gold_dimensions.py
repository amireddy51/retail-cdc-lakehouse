# Step 42.2.1 — Gold Dimension Transformation Tests
# Purpose: Validate customer and product dimension contracts independently.

from datetime import datetime, timezone
from decimal import Decimal

from src.gold_dimensions import (
    build_dim_customer,
    build_dim_product,
)

from src.silver_schemas import (
    SILVER_CUSTOMER_SCHEMA,
    SILVER_PRODUCT_SCHEMA,
)

from src.gold_schemas import (
    DIM_CUSTOMER_SCHEMA,
    DIM_PRODUCT_SCHEMA,
)


def run_gold_dimension_tests(spark):
    """Execute isolated Gold dimension transformation tests."""

    results = []

    def check(name, condition):
        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def business_schema(schema):
        return type(schema)([
            field
            for field in schema.fields
            if not field.name.startswith("_")
        ])

    def schema_signature(schema):
        return [
            (field.name, field.dataType.simpleString())
            for field in schema.fields
        ]

    timestamp = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    # Prepare isolated Silver customer fixtures.

    customers = spark.createDataFrame(
        [
            {
                "customer_id": "C001",
                "customer_name": "Customer One",
                "email": "customer1@example.com",
                "city": "Dallas",
                "state": "TX",
                "created_at": timestamp,
                "_record_hash": "customer_hash_1",
                "_created_at": timestamp,
                "_updated_at": timestamp,
            },
            {
                "customer_id": "C002",
                "customer_name": "Customer Two",
                "email": None,
                "city": None,
                "state": None,
                "created_at": timestamp,
                "_record_hash": "customer_hash_2",
                "_created_at": timestamp,
                "_updated_at": timestamp,
            },
        ],
        schema=SILVER_CUSTOMER_SCHEMA,
    )

    # Prepare isolated Silver product fixtures.

    products = spark.createDataFrame(
        [
            {
                "product_id": "P001",
                "product_name": "Laptop",
                "category": "Electronics",
                "unit_price": Decimal("999.99"),
                "active_flag": True,
                "_record_hash": "product_hash_1",
                "_created_at": timestamp,
                "_updated_at": timestamp,
            },
            {
                "product_id": "P002",
                "product_name": "Headphones",
                "category": "Electronics",
                "unit_price": Decimal("49.95"),
                "active_flag": False,
                "_record_hash": "product_hash_2",
                "_created_at": timestamp,
                "_updated_at": timestamp,
            },
        ],
        schema=SILVER_PRODUCT_SCHEMA,
    )

    customer_dim = build_dim_customer(customers)
    product_dim = build_dim_product(products)

    customer_contract = business_schema(
        DIM_CUSTOMER_SCHEMA
    )

    product_contract = business_schema(
        DIM_PRODUCT_SCHEMA
    )

    # Independently defined expected business records.

    expected_customers = spark.createDataFrame(
        [
            (
                "C001",
                "Customer One",
                "Dallas",
                "TX",
                timestamp,
            ),
            (
                "C002",
                "Customer Two",
                None,
                None,
                timestamp,
            ),
        ],
        schema=customer_contract,
    )

    expected_products = spark.createDataFrame(
        [
            (
                "P001",
                "Laptop",
                "Electronics",
                Decimal("999.99"),
                True,
            ),
            (
                "P002",
                "Headphones",
                "Electronics",
                Decimal("49.95"),
                False,
            ),
        ],
        schema=product_contract,
    )

    print("=" * 60)
    print("GOLD DIMENSION TRANSFORMATION TESTS")
    print("=" * 60)

    # Test 1 — Customer schema and privacy projection.

    check(
        "Customer dimension schema and privacy projection",
        schema_signature(customer_dim.schema)
        == schema_signature(customer_contract),
    )

    # Test 2 — Product schema and decimal precision.

    check(
        "Product dimension schema and decimal precision",
        schema_signature(product_dim.schema)
        == schema_signature(product_contract),
    )

    # Test 3 — Customer mapping and nullable attributes.

    check(
        "Customer mapping and nullable attribute preservation",
        customer_dim.orderBy("customer_id").collect()
        == expected_customers.orderBy("customer_id").collect(),
    )

    # Test 4 — Product mapping and inactive product retention.

    check(
        "Product mapping and inactive product retention",
        product_dim.orderBy("product_id").collect()
        == expected_products.orderBy("product_id").collect(),
    )

    # Test 5 — Empty customer input.

    check(
        "Empty customer input handling",
        build_dim_customer(customers.limit(0)).count() == 0,
    )

    # Test 6 — Empty product input.

    check(
        "Empty product input handling",
        build_dim_product(products.limit(0)).count() == 0,
    )

    # Test 7 — Customer duplicates are not silently removed.

    check(
        "Customer duplicate occurrence preservation",
        build_dim_customer(
            customers.unionByName(customers)
        ).count() == 4,
    )

    # Test 8 — Product duplicates are not silently removed.

    check(
        "Product duplicate occurrence preservation",
        build_dim_product(
            products.unionByName(products)
        ).count() == 4,
    )

    print("\n" + "=" * 60)
    print("GOLD DIMENSION TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 8")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(
        f"GOLD DIMENSION TRANSFORMATION TESTS: "
        f"{len(results)}/8 PASS"
    )

    return {
        "total": 8,
        "passed": len(results),
        "failed": 0,
    }

# Step 43.2.1 — Gold Date Dimension Tests
# Purpose: Validate calendar completeness, leap years and ISO weekdays.


def run_gold_date_tests(spark):
    """Execute isolated date dimension transformation tests."""

    from datetime import date, timedelta

    from src.gold_dimensions import build_dim_date
    from src.gold_schemas import DIM_DATE_SCHEMA

    results = []

    def check(name, condition):
        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    # Isolated fixtures containing duplicate dates,
    # nonconsecutive years and soft-deleted orders.

    orders = spark.createDataFrame(
        [
            (date(2026, 1, 1), False),
            (date(2026, 1, 1), False),
            (date(2026, 6, 15), False),
            (date(2028, 2, 29), True),
        ],
        schema="order_date DATE, is_deleted BOOLEAN",
    )

    date_dim = build_dim_date(orders)

    # Collection is restricted to the fixed test dataset.

    actual = date_dim.orderBy("full_date").collect()

    actual_schema = [
        (field.name, field.dataType.simpleString())
        for field in date_dim.schema.fields
    ]

    expected_schema = [
        (field.name, field.dataType.simpleString())
        for field in DIM_DATE_SCHEMA.fields
    ]

    print("=" * 60)
    print("GOLD DATE DIMENSION TESTS")
    print("=" * 60)

    # Test 1 — Schema contract.

    check(
        "Date dimension schema contract",
        actual_schema == expected_schema,
    )

    # Test 2 — Complete calendar years.

    check(
        "Complete calendar year generation",
        len(actual) == 731
        and sum(row.year == 2026 for row in actual) == 365
        and sum(row.year == 2028 for row in actual) == 366,
    )

    # Test 3 — Date and logical-key uniqueness.

    check(
        "Calendar date and date-key uniqueness",
        len({row.date_key for row in actual}) == 731
        and len({row.full_date for row in actual}) == 731,
    )

    # Test 4 — Leap year and nonconsecutive year handling.

    lookup = {
        row.full_date: row
        for row in actual
    }

    check(
        "Leap-year and nonconsecutive-year handling",
        date(2028, 2, 29) in lookup
        and not any(row.year == 2027 for row in actual),
    )

    # Test 5 — Independently verify every calendar attribute.

    month_names = (
        "January", "February", "March", "April",
        "May", "June", "July", "August",
        "September", "October", "November", "December",
    )

    day_names = (
        "Monday", "Tuesday", "Wednesday",
        "Thursday", "Friday", "Saturday", "Sunday",
    )

    expected = []

    for year in (2026, 2028):

        current = date(year, 1, 1)
        end = date(year, 12, 31)

        while current <= end:

            expected.append((
                int(current.strftime("%Y%m%d")),
                current,
                current.year,
                (current.month - 1) // 3 + 1,
                current.month,
                month_names[current.month - 1],
                current.strftime("%Y-%m"),
                current.day,
                current.isoweekday(),
                day_names[current.weekday()],
                current.isoweekday() in (6, 7),
            ))

            current += timedelta(days=1)

    check(
        "Independent calendar attribute reconciliation",
        [tuple(row) for row in actual] == expected,
    )

    # Test 6 — ISO weekday and weekend rules.

    check(
        "ISO weekday numbering and weekend identification",
        lookup[date(2026, 1, 3)].day_of_week == 6
        and lookup[date(2026, 1, 3)].is_weekend
        and lookup[date(2026, 1, 4)].day_of_week == 7
        and lookup[date(2026, 1, 4)].is_weekend
        and lookup[date(2026, 1, 5)].day_of_week == 1
        and not lookup[date(2026, 1, 5)].is_weekend,
    )

    # Test 7 — Calendar coverage for soft-deleted orders.

    deleted_only = orders.filter("is_deleted = true")

    check(
        "Soft-deleted order calendar coverage",
        build_dim_date(deleted_only).count() == 366,
    )

    # Test 8 — Empty source handling.

    check(
        "Empty order input handling",
        build_dim_date(orders.limit(0)).count() == 0,
    )

    print("\n" + "=" * 60)
    print("GOLD DATE DIMENSION TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 8")
    print(f"Passed: {len(results)}")
    print("Failed: 0")
    print(
        f"GOLD DATE DIMENSION TESTS: "
        f"{len(results)}/8 PASS"
    )

    return {
        "total": 8,
        "passed": len(results),
        "failed": 0,
    }