# ============================================================
# Step 34.2 — CDC Validation Tests
#
# Purpose:
# - Validate INSERT, UPDATE and DELETE events.
# - Verify mandatory metadata and business payload rules.
# - Confirm invalid events receive appropriate error codes.
# ============================================================

from datetime import date, datetime, timezone
from decimal import Decimal

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.cdc_validation import validate_cdc_events


def run_cdc_validation_tests(spark):
    timestamp = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )

    base_event = {
        "event_id": "EVT001",
        "operation": "I",
        "event_sequence": 2001,
        "event_timestamp": timestamp,
        "order_id": "ORD001",
        "customer_id": "C001",
        "product_id": "P001",
        "order_date": date(2026, 1, 1),
        "quantity": 2,
        "unit_price": Decimal("100.00"),
        "order_status": "COMPLETED",
        "updated_at": timestamp,
    }

    delete_payload = {
        "operation": "D",
        "customer_id": None,
        "product_id": None,
        "order_date": None,
        "quantity": None,
        "unit_price": None,
        "order_status": None,
        "updated_at": None,
    }

    test_cases = [
        ("valid_insert", {}, []),

        ("valid_update", {"operation": "U"}, []),

        ("valid_delete", delete_payload, []),

        ("missing_event_id", {"event_id": None},
         ["INVALID_EVENT_ID"]),

        ("blank_event_id", {"event_id": " "},
         ["INVALID_EVENT_ID"]),

        ("invalid_order_id", {"order_id": ""},
         ["INVALID_ORDER_ID"]),

        ("unsupported_operation", {"operation": "X"},
         ["INVALID_OPERATION"]),

        ("missing_operation", {"operation": None},
         ["INVALID_OPERATION"]),

        ("negative_sequence", {"event_sequence": -1},
         ["INVALID_EVENT_SEQUENCE"]),

        ("missing_sequence", {"event_sequence": None},
         ["INVALID_EVENT_SEQUENCE"]),

        ("missing_event_timestamp", {"event_timestamp": None},
         ["MISSING_EVENT_TIMESTAMP"]),

        ("missing_customer", {"customer_id": None},
         ["INVALID_CUSTOMER_ID"]),

        ("missing_product", {"product_id": None},
         ["INVALID_PRODUCT_ID"]),

        ("missing_order_date", {"order_date": None},
         ["MISSING_ORDER_DATE"]),

        ("zero_quantity", {"quantity": 0},
         ["INVALID_QUANTITY"]),

        ("negative_price", {"unit_price": Decimal("-1.00")},
         ["INVALID_UNIT_PRICE"]),

        ("invalid_status", {"order_status": "UNKNOWN"},
         ["INVALID_ORDER_STATUS"]),

        ("missing_updated_at", {"updated_at": None},
         ["MISSING_UPDATED_AT"]),

        ("invalid_delete_identity",
         {**delete_payload, "order_id": None},
         ["INVALID_ORDER_ID"]),

        ("incomplete_update",
         {"operation": "U", "quantity": None},
         ["INVALID_QUANTITY"]),

        ("multiple_errors",
         {"quantity": 0, "order_status": "UNKNOWN"},
         ["INVALID_QUANTITY", "INVALID_ORDER_STATUS"]),
    ]

    rows = [
        {
            **base_event,
            **overrides,
            "test_case": name,
        }
        for name, overrides, _ in test_cases
    ]

    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
    )

    schema = StructType([
        *ORDER_CDC_SCHEMA.fields,
        StructField("test_case", StringType(), False),
    ])

    source_df = spark.createDataFrame(rows, schema)

    actual_results = {
        row["test_case"]: set(row["_dq_errors"])
        for row in validate_cdc_events(source_df)
        .select("test_case", "_dq_errors")
        .collect()
    }

    for name, _, expected_errors in test_cases:
        assert actual_results[name] == set(expected_errors), (
            f"{name}: Expected={expected_errors}, "
            f"Actual={actual_results[name]}"
        )

        print(f"{name}: PASS")

    print(
        f"CDC VALIDATION TESTS: "
        f"{len(test_cases)}/{len(test_cases)} PASS"
    )