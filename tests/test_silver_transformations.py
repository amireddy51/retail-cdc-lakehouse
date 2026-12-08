# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 14 — Silver Transformation Unit Testing
#
# Purpose:
# - Validate customer and product transformations.
# - Verify accepted and rejected record separation.
# - Verify target column names and data types.
# - Validate deterministic business record hashing.
# - Verify technical metadata generation.
# ============================================================

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from pyspark.sql import SparkSession

from src.bronze_schemas import (
    CUSTOMER_SCHEMA,
    PRODUCT_SCHEMA,
)

from src.silver_schemas import (
    SILVER_CUSTOMER_SCHEMA,
    SILVER_PRODUCT_SCHEMA,
)

from src.silver_transformations import (
    transform_customers,
    transform_products,
)


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


CREATED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def customer_record(customer_id, name="Customer A"):
    return (
        customer_id,
        name,
        None,
        "Dallas",
        "TX",
        CREATED_AT,
    )


def product_record(product_id, price=Decimal("100.00")):
    return (
        product_id,
        "Product A",
        "Electronics",
        price,
        True,
    )


def schema_signature(schema):
    return [
        (field.name, field.dataType.simpleString())
        for field in schema.fields
    ]


def test_valid_customer_transformation(spark):

    df = spark.createDataFrame(
        [customer_record("C001")],
        CUSTOMER_SCHEMA,
    )

    accepted, rejected = transform_customers(df)

    assert accepted.count() == 1
    assert rejected.count() == 0

    assert schema_signature(accepted.schema) == (
        schema_signature(SILVER_CUSTOMER_SCHEMA)
    )


def test_invalid_customer_rejected(spark):

    df = spark.createDataFrame(
        [customer_record("C001", None)],
        CUSTOMER_SCHEMA,
    )

    accepted, rejected = transform_customers(df)

    assert accepted.count() == 0
    assert rejected.count() == 1

    assert "MISSING_CUSTOMER_NAME" in (
        rejected.first()["_dq_errors"]
    )


def test_duplicate_customers_rejected(spark):

    df = spark.createDataFrame(
        [
            customer_record("C001"),
            customer_record("C001"),
            customer_record("C002"),
        ],
        CUSTOMER_SCHEMA,
    )

    accepted, rejected = transform_customers(df)

    assert accepted.count() == 1
    assert rejected.count() == 2
    assert accepted.first()["customer_id"] == "C002"


def test_valid_product_transformation(spark):

    df = spark.createDataFrame(
        [product_record("P001")],
        PRODUCT_SCHEMA,
    )

    accepted, rejected = transform_products(df)

    assert accepted.count() == 1
    assert rejected.count() == 0

    assert schema_signature(accepted.schema) == (
        schema_signature(SILVER_PRODUCT_SCHEMA)
    )

    assert accepted.first()["unit_price"] == Decimal("100.00")


def test_invalid_product_rejected(spark):

    df = spark.createDataFrame(
        [product_record("P001", Decimal("-10.00"))],
        PRODUCT_SCHEMA,
    )

    accepted, rejected = transform_products(df)

    assert accepted.count() == 0
    assert rejected.count() == 1

    assert "INVALID_UNIT_PRICE" in (
        rejected.first()["_dq_errors"]
    )


def test_duplicate_products_rejected(spark):

    df = spark.createDataFrame(
        [
            product_record("P001"),
            product_record("P001"),
            product_record("P002"),
        ],
        PRODUCT_SCHEMA,
    )

    accepted, rejected = transform_products(df)

    assert accepted.count() == 1
    assert rejected.count() == 2
    assert accepted.first()["product_id"] == "P002"


def test_deterministic_record_hash(spark):

    df = spark.createDataFrame(
        [customer_record("C001")],
        CUSTOMER_SCHEMA,
    )

    first, _ = transform_customers(df)
    second, _ = transform_customers(df)

    assert first.first()["_record_hash"] == (
        second.first()["_record_hash"]
    )


def test_changed_business_data_changes_hash(spark):

    df = spark.createDataFrame(
        [
            customer_record("C001", "Customer A"),
            customer_record("C002", "Customer A"),
        ],
        CUSTOMER_SCHEMA,
    )

    changed_df = spark.createDataFrame(
        [
            customer_record("C001", "Customer Updated"),
            customer_record("C002", "Customer A"),
        ],
        CUSTOMER_SCHEMA,
    )

    original, _ = transform_customers(df)
    changed, _ = transform_customers(changed_df)

    original_hashes = {
        row["customer_id"]: row["_record_hash"]
        for row in original.collect()
    }

    changed_hashes = {
        row["customer_id"]: row["_record_hash"]
        for row in changed.collect()
    }

    assert original_hashes["C001"] != changed_hashes["C001"]
    assert original_hashes["C002"] == changed_hashes["C002"]


def test_technical_metadata(spark):

    df = spark.createDataFrame(
        [customer_record("C001")],
        CUSTOMER_SCHEMA,
    )

    accepted, _ = transform_customers(df)

    result = accepted.first()

    assert len(result["_record_hash"]) == 64
    assert result["_created_at"] is not None
    assert result["_updated_at"] is not None
    assert result["_created_at"] == result["_updated_at"]


def test_empty_input(spark):

    df = spark.createDataFrame([], CUSTOMER_SCHEMA)

    accepted, rejected = transform_customers(df)

    assert accepted.count() == 0
    assert rejected.count() == 0

# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 18 — Initial Order Transformation Unit Testing
#
# Purpose:
# - Validate initial order transformations.
# - Verify business rules and referential integrity.
# - Verify duplicate order rejection.
# - Validate initial CDC ordering metadata.
# - Verify Silver order schema and record hashing.
# ============================================================

from datetime import date

from src.bronze_schemas import ORDER_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_transformations import transform_initial_orders


@pytest.fixture
def parent_records(spark):

    customers = spark.createDataFrame(
        [("C001",)],
        "customer_id STRING",
    )

    products = spark.createDataFrame(
        [("P001",)],
        "product_id STRING",
    )

    return customers, products


def order_record(
    order_id="O001",
    customer_id="C001",
    product_id="P001",
    quantity=2,
    price=Decimal("100.00"),
    status="COMPLETED",
    sequence=1001,
):
    return (
        order_id,
        customer_id,
        product_id,
        date(2026, 1, 1),
        quantity,
        price,
        status,
        sequence,
        CREATED_AT,
    )


def prepare_orders(spark, records, parent_records):

    orders = spark.createDataFrame(
        records,
        ORDER_SCHEMA,
    )

    customers, products = parent_records

    return transform_initial_orders(
        orders,
        customers,
        products,
    )


def test_valid_initial_order(spark, parent_records):

    accepted, rejected = prepare_orders(
        spark,
        [order_record()],
        parent_records,
    )

    assert accepted.count() == 1
    assert rejected.count() == 0

    result = accepted.first()

    assert result["order_id"] == "O001"
    assert result["quantity"] == 2
    assert result["unit_price"] == Decimal("100.00")
    assert result["order_status"] == "COMPLETED"

    assert schema_signature(accepted.schema) == (
        schema_signature(SILVER_ORDER_SCHEMA)
    )


def test_initial_cdc_metadata(spark, parent_records):

    accepted, _ = prepare_orders(
        spark,
        [order_record(sequence=1001)],
        parent_records,
    )

    result = accepted.first()

    assert result["is_deleted"] is False
    assert result["last_event_id"] is None
    assert result["last_event_sequence"] == 1001

    assert result["last_event_timestamp"] == (
        result["source_updated_at"]
    )

    assert result["_created_at"] is not None
    assert result["_created_at"] == result["_updated_at"]


@pytest.mark.parametrize(
    "overrides, expected_error",
    [
        ({"quantity": 0}, "INVALID_QUANTITY"),
        ({"price": Decimal("-10.00")}, "INVALID_UNIT_PRICE"),
        ({"status": "UNKNOWN"}, "INVALID_ORDER_STATUS"),
        ({"sequence": -1}, "INVALID_SOURCE_SEQUENCE"),
        ({"customer_id": "C999"}, "CUSTOMER_NOT_FOUND"),
        ({"product_id": "P999"}, "PRODUCT_NOT_FOUND"),
    ],
)
def test_invalid_initial_orders(
    spark,
    parent_records,
    overrides,
    expected_error,
):

    accepted, rejected = prepare_orders(
        spark,
        [order_record(**overrides)],
        parent_records,
    )

    assert accepted.count() == 0
    assert rejected.count() == 1

    assert expected_error in rejected.first()["_dq_errors"]


def test_duplicate_initial_orders(spark, parent_records):

    accepted, rejected = prepare_orders(
        spark,
        [
            order_record("O001"),
            order_record("O001"),
            order_record("O002"),
        ],
        parent_records,
    )

    assert accepted.count() == 1
    assert rejected.count() == 2

    assert accepted.first()["order_id"] == "O002"

    assert rejected.filter(
        "array_contains(_dq_errors, 'DUPLICATE_BUSINESS_KEY')"
    ).count() == 2


def test_initial_order_hash_determinism(
    spark,
    parent_records,
):

    records = [order_record()]

    first, _ = prepare_orders(
        spark, records, parent_records
    )

    second, _ = prepare_orders(
        spark, records, parent_records
    )

    first_hash = first.first()["_record_hash"]
    second_hash = second.first()["_record_hash"]

    assert len(first_hash) == 64
    assert first_hash == second_hash


def test_initial_order_changed_content_hash(
    spark,
    parent_records,
):

    original, _ = prepare_orders(
        spark,
        [order_record(quantity=2)],
        parent_records,
    )

    changed, _ = prepare_orders(
        spark,
        [order_record(quantity=3)],
        parent_records,
    )

    assert original.first()["_record_hash"] != (
        changed.first()["_record_hash"]
    )


def test_empty_initial_orders(spark, parent_records):

    accepted, rejected = prepare_orders(
        spark,
        [],
        parent_records,
    )

    assert accepted.count() == 0
    assert rejected.count() == 0