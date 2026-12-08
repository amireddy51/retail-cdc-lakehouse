"""Explicit schemas for validated Silver business entities."""

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# Customer schema

SILVER_CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), False),
    StructField("email", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("created_at", TimestampType(), False),
    StructField("_record_hash", StringType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])


# Product schema

SILVER_PRODUCT_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("unit_price", DecimalType(18, 2), False),
    StructField("active_flag", BooleanType(), False),
    StructField("_record_hash", StringType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])


# Order schema

SILVER_ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("order_date", DateType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("unit_price", DecimalType(18, 2), False),
    StructField("order_status", StringType(), False),
    StructField("source_updated_at", TimestampType(), False),
    StructField("is_deleted", BooleanType(), False),
    StructField("last_event_id", StringType(), True),
    StructField("last_event_sequence", LongType(), False),
    StructField("last_event_timestamp", TimestampType(), False),
    StructField("_record_hash", StringType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])