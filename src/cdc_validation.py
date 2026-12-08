# ============================================================
# Step 34 — CDC Event Validation
#
# Purpose:
# - Validate CDC event identity and ordering metadata.
# - Validate INSERT and UPDATE business payloads.
# - Allow DELETE events without a full business payload.
# - Reuse existing Silver validation rules.
# ============================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.silver_validation import (
    apply_rules,
    invalid_identifier,
    missing_required,
    non_positive,
    VALID_ORDER_STATUSES,
)


def validate_cdc_events(df: DataFrame) -> DataFrame:
    operation = F.col("operation")
    requires_payload = operation.isin("I", "U")

    rules = {
        "INVALID_EVENT_ID": invalid_identifier("event_id"),

        "INVALID_ORDER_ID": invalid_identifier("order_id"),

        "INVALID_OPERATION": (
            operation.isNull()
            | ~operation.isin("I", "U", "D")
        ),

        "INVALID_EVENT_SEQUENCE": (
            F.col("event_sequence").isNull()
            | (F.col("event_sequence") < 0)
        ),

        "MISSING_EVENT_TIMESTAMP": (
            missing_required("event_timestamp")
        ),

        "INVALID_CUSTOMER_ID": (
            requires_payload
            & invalid_identifier("customer_id")
        ),

        "INVALID_PRODUCT_ID": (
            requires_payload
            & invalid_identifier("product_id")
        ),

        "MISSING_ORDER_DATE": (
            requires_payload
            & missing_required("order_date")
        ),

        "INVALID_QUANTITY": (
            requires_payload
            & non_positive("quantity")
        ),

        "INVALID_UNIT_PRICE": (
            requires_payload
            & non_positive("unit_price")
        ),

        "INVALID_ORDER_STATUS": (
            requires_payload
            & (
                F.col("order_status").isNull()
                | ~F.col("order_status").isin(
                    *VALID_ORDER_STATUSES
                )
            )
        ),

        "MISSING_UPDATED_AT": (
            requires_payload
            & missing_required("updated_at")
        ),
    }

    return apply_rules(df, rules)