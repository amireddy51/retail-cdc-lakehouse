# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 5 — Business Data-Quality Unit Testing
#
# Purpose:
# - Validate business rules using controlled test data.
# - Verify valid and invalid records.
# - Verify multiple validation errors per record.
# - Prevent regression in Silver validation logic.
# ============================================================

from datetime import date, datetime
from decimal import Decimal

import pytest

from pyspark.sql import SparkSession

from src.bronze_schemas import (
    CUSTOMER_SCHEMA,
    PRODUCT_SCHEMA,
    ORDER_SCHEMA,
)

from src.silver_validation import (
    validate_customers,
    validate_products,
    validate_orders,
)


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


@pytest.mark.parametrize(
    "customer_id, expected",
    [
        ("C001", []),
        (None, ["INVALID_CUSTOMER_ID"]),
        ("", ["INVALID_CUSTOMER_ID"]),
        (" C001", ["INVALID_CUSTOMER_ID"]),
        ("C001 ", ["INVALID_CUSTOMER_ID"]),
    ],
)
def test_customer_identifier(spark, customer_id, expected):

    df = spark.createDataFrame(
        [
            (
                customer_id,
                "Test Customer",
                None,
                "Dallas",
                "TX",
                datetime(2026, 1, 1),
            )
        ],
        CUSTOMER_SCHEMA,
    )

    result = validate_customers(df).first()

    assert result["_dq_errors"] == expected


@pytest.mark.parametrize(
    "price, expected",
    [
        (Decimal("100.00"), []),
        (Decimal("0.00"), ["INVALID_UNIT_PRICE"]),
        (Decimal("-25.00"), ["INVALID_UNIT_PRICE"]),
        (None, ["INVALID_UNIT_PRICE"]),
    ],
)
def test_product_price(spark, price, expected):

    df = spark.createDataFrame(
        [
            (
                "P001",
                "Test Product",
                "Electronics",
                price,
                True,
            )
        ],
        PRODUCT_SCHEMA,
    )

    result = validate_products(df).first()

    assert result["_dq_errors"] == expected


@pytest.mark.parametrize(
    "quantity, status, sequence, expected",
    [
        (2, "COMPLETED", 1001, []),
        (0, "COMPLETED", 1001, ["INVALID_QUANTITY"]),
        (-1, "COMPLETED", 1001, ["INVALID_QUANTITY"]),
        (None, "COMPLETED", 1001, ["INVALID_QUANTITY"]),
        (2, "UNKNOWN", 1001, ["INVALID_ORDER_STATUS"]),
        (2, None, 1001, ["INVALID_ORDER_STATUS"]),
        (2, "COMPLETED", -1, ["INVALID_SOURCE_SEQUENCE"]),
        (2, "COMPLETED", None, ["INVALID_SOURCE_SEQUENCE"]),
        (
            0,
            "UNKNOWN",
            -1,
            [
                "INVALID_QUANTITY",
                "INVALID_ORDER_STATUS",
                "INVALID_SOURCE_SEQUENCE",
            ],
        ),
    ],
)
def test_order_business_rules(
    spark,
    quantity,
    status,
    sequence,
    expected,
):

    df = spark.createDataFrame(
        [
            (
                "O001",
                "C001",
                "P001",
                date(2026, 1, 1),
                quantity,
                Decimal("100.00"),
                status,
                sequence,
                datetime(2026, 1, 1),
            )
        ],
        ORDER_SCHEMA,
    )

    result = validate_orders(df).first()

    assert sorted(result["_dq_errors"]) == sorted(expected)