# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 11 — Rejection Handling Unit Testing
#
# Purpose:
# - Verify rejection record generation.
# - Validate deterministic rejection identifiers.
# - Verify multiple rejection reasons.
# - Verify duplicate rejection prevention.
# - Preserve source lineage and record payload.
# ============================================================

import json

import pytest

from pyspark.sql import SparkSession

from src.silver_rejections import build_rejections


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


TEST_SCHEMA = """
    customer_id STRING,
    customer_name STRING,
    _source_file STRING,
    _dq_errors ARRAY<STRING>
"""

PAYLOAD_COLUMNS = ["customer_id", "customer_name"]

BATCH_ID = "test_batch_001"


def create_rejections(spark, records, batch_id=BATCH_ID):

    df = spark.createDataFrame(records, TEST_SCHEMA)

    return build_rejections(
        df=df,
        dataset="customers",
        key_column="customer_id",
        batch_id=batch_id,
        payload_columns=PAYLOAD_COLUMNS,
    )


def test_valid_record_not_rejected(spark):

    result = create_rejections(
        spark,
        [("C001", "Customer A", "customers.csv", [])],
    )

    assert result.count() == 0


def test_invalid_record_rejected(spark):

    result = create_rejections(
        spark,
        [
            (
                "C001",
                None,
                "customers.csv",
                ["MISSING_CUSTOMER_NAME"],
            )
        ],
    ).first()

    assert result["dataset"] == "customers"
    assert result["record_key"] == "C001"
    assert result["source_file"] == "customers.csv"
    assert result["reason_code"] == "MISSING_CUSTOMER_NAME"
    assert result["batch_id"] == BATCH_ID
    assert result["event_id"] is None
    assert len(result["rejection_id"]) == 64
    assert result["rejected_at"] is not None


def test_multiple_rejection_reasons(spark):

    result = create_rejections(
        spark,
        [
            (
                None,
                None,
                "customers.csv",
                [
                    "INVALID_CUSTOMER_ID",
                    "MISSING_CUSTOMER_NAME",
                ],
            )
        ],
    ).collect()

    assert len(result) == 2

    assert {row["reason_code"] for row in result} == {
        "INVALID_CUSTOMER_ID",
        "MISSING_CUSTOMER_NAME",
    }

    assert len({row["rejection_id"] for row in result}) == 2


def test_deterministic_rejection_id(spark):

    records = [
        (
            "C001",
            None,
            "customers.csv",
            ["MISSING_CUSTOMER_NAME"],
        )
    ]

    first = create_rejections(spark, records).first()
    second = create_rejections(spark, records).first()

    assert first["rejection_id"] == second["rejection_id"]


def test_duplicate_rejection_prevention(spark):

    record = (
        "C001",
        None,
        "customers.csv",
        ["MISSING_CUSTOMER_NAME"],
    )

    result = create_rejections(
        spark,
        [record, record],
    )

    assert result.count() == 1


def test_rejected_payload_preserved(spark):

    result = create_rejections(
        spark,
        [
            (
                None,
                "",
                "customers.csv",
                ["INVALID_CUSTOMER_ID"],
            )
        ],
    ).first()

    payload = json.loads(result["record_payload"])

    assert payload == {
        "customer_id": None,
        "customer_name": "",
    }


def test_different_batches_have_different_ids(spark):

    records = [
        (
            "C001",
            None,
            "customers.csv",
            ["MISSING_CUSTOMER_NAME"],
        )
    ]

    first = create_rejections(
        spark, records, "batch_001"
    ).first()

    second = create_rejections(
        spark, records, "batch_002"
    ).first()

    assert first["rejection_id"] != second["rejection_id"]


def test_different_sources_have_different_ids(spark):

    result = create_rejections(
        spark,
        [
            (
                "C001",
                None,
                "customers_001.csv",
                ["MISSING_CUSTOMER_NAME"],
            ),
            (
                "C001",
                None,
                "customers_002.csv",
                ["MISSING_CUSTOMER_NAME"],
            ),
        ],
    ).collect()

    assert len(result) == 2
    assert len({row["rejection_id"] for row in result}) == 2