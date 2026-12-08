# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 7 — Duplicate Business Key Unit Testing
#
# Purpose:
# - Verify unique business keys are accepted.
# - Verify all duplicate records are flagged.
# - Preserve existing data-quality errors.
# - Verify target uniqueness enforcement.
# ============================================================

import pytest

from pyspark.sql import SparkSession

from src.silver_quality import (
    validate_duplicate_keys,
    assert_unique_key,
)


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


TEST_SCHEMA = """
    customer_id STRING,
    _dq_errors ARRAY<STRING>
"""


def test_unique_business_keys(spark):

    df = spark.createDataFrame(
        [("C001", []), ("C002", [])],
        TEST_SCHEMA,
    )

    result = validate_duplicate_keys(df, "customer_id")

    assert result.filter("size(_dq_errors) > 0").count() == 0
    assert result.count() == 2


def test_duplicate_business_keys(spark):

    df = spark.createDataFrame(
        [("C001", []), ("C001", []), ("C002", [])],
        TEST_SCHEMA,
    )

    result = validate_duplicate_keys(df, "customer_id")

    assert result.filter(
        "array_contains(_dq_errors, 'DUPLICATE_BUSINESS_KEY')"
    ).count() == 2

    assert result.filter("size(_dq_errors) = 0").count() == 1
    assert result.count() == 3


def test_existing_errors_preserved(spark):

    df = spark.createDataFrame(
        [
            ("C001", ["MISSING_CUSTOMER_NAME"]),
            ("C001", []),
        ],
        TEST_SCHEMA,
    )

    result = validate_duplicate_keys(df, "customer_id")

    assert result.filter(
        "array_contains(_dq_errors, 'MISSING_CUSTOMER_NAME') "
        "AND array_contains(_dq_errors, 'DUPLICATE_BUSINESS_KEY')"
    ).count() == 1


def test_null_business_key(spark):

    df = spark.createDataFrame(
        [
            (None, ["INVALID_CUSTOMER_ID"]),
            (None, ["INVALID_CUSTOMER_ID"]),
        ],
        TEST_SCHEMA,
    )

    result = validate_duplicate_keys(df, "customer_id")

    assert result.filter(
        "array_contains(_dq_errors, 'DUPLICATE_BUSINESS_KEY')"
    ).count() == 0

    assert result.count() == 2


@pytest.mark.parametrize(
    "keys, should_fail",
    [
        (["C001", "C002"], False),
        (["C001", "C001"], True),
        (["C001", None], True),
        ([], False),
    ],
)
def test_target_key_integrity(spark, keys, should_fail):

    df = spark.createDataFrame(
        [(key,) for key in keys],
        "customer_id STRING",
    )

    if should_fail:
        with pytest.raises(
            ValueError,
            match="Business-key integrity violation",
        ):
            assert_unique_key(df, "customer_id")
    else:
        assert_unique_key(df, "customer_id")

 # ============================================================
# Phase 3 — Silver Layer Implementation
# Step 9 — Referential Integrity Unit Testing
#
# Purpose:
# - Verify valid customer and product references.
# - Detect missing parent records.
# - Preserve existing data-quality errors.
# - Ensure joins do not multiply order records.
# ============================================================

from src.silver_quality import validate_order_references


@pytest.mark.parametrize(
    "customer_id, product_id, existing_errors, expected",
    [
        ("C001", "P001", [], []),

        ("C999", "P001", [], ["CUSTOMER_NOT_FOUND"]),

        ("C001", "P999", [], ["PRODUCT_NOT_FOUND"]),

        (
            "C999",
            "P999",
            [],
            ["CUSTOMER_NOT_FOUND", "PRODUCT_NOT_FOUND"],
        ),

        (
            None,
            "P001",
            ["INVALID_CUSTOMER_ID"],
            ["INVALID_CUSTOMER_ID"],
        ),

        (
            "C001",
            None,
            ["INVALID_PRODUCT_ID"],
            ["INVALID_PRODUCT_ID"],
        ),

        (
            "C999",
            "P001",
            ["INVALID_QUANTITY"],
            ["INVALID_QUANTITY", "CUSTOMER_NOT_FOUND"],
        ),
    ],
)
def test_order_references(
    spark,
    customer_id,
    product_id,
    existing_errors,
    expected,
):

    customers = spark.createDataFrame(
        [("C001",)],
        "customer_id STRING",
    )

    products = spark.createDataFrame(
        [("P001",)],
        "product_id STRING",
    )

    orders = spark.createDataFrame(
        [
            (
                "O001",
                customer_id,
                product_id,
                existing_errors,
            )
        ],
        """
        order_id STRING,
        customer_id STRING,
        product_id STRING,
        _dq_errors ARRAY<STRING>
        """,
    )

    result = validate_order_references(
        orders,
        customers,
        products,
    ).collect()

    assert len(result) == 1
    assert sorted(result[0]["_dq_errors"]) == sorted(expected)


def test_reference_join_cardinality(spark):

    customers = spark.createDataFrame(
        [("C001",), ("C001",)],
        "customer_id STRING",
    )

    products = spark.createDataFrame(
        [("P001",), ("P001",)],
        "product_id STRING",
    )

    orders = spark.createDataFrame(
        [
            ("O001", "C001", "P001", []),
            ("O002", "C001", "P001", []),
        ],
        """
        order_id STRING,
        customer_id STRING,
        product_id STRING,
        _dq_errors ARRAY<STRING>
        """,
    )

    result = validate_order_references(
        orders,
        customers,
        products,
    ).collect()

    assert len(result) == 2
    assert {row["order_id"] for row in result} == {"O001", "O002"}
    assert all(not row["_dq_errors"] for row in result)