# Step 41.1 — Gold Schema Contracts
# Purpose: Define analytical and publication metadata schemas.

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DecimalType,
    BooleanType,
    DateType,
    TimestampType,
    MapType,
)


# Customer dimension — SCD Type 1

DIM_CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), False),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("customer_since", TimestampType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])


# Product dimension — SCD Type 1

DIM_PRODUCT_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("current_unit_price", DecimalType(18, 2), False),
    StructField("active_flag", BooleanType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])


# Date dimension — insert-only calendar

DIM_DATE_SCHEMA = StructType([
    StructField("date_key", IntegerType(), False),
    StructField("full_date", DateType(), False),
    StructField("year", IntegerType(), False),
    StructField("quarter", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("month_name", StringType(), False),
    StructField("year_month", StringType(), False),
    StructField("day_of_month", IntegerType(), False),
    StructField("day_of_week", IntegerType(), False),
    StructField("day_name", StringType(), False),
    StructField("is_weekend", BooleanType(), False),
])


# Order fact — one record per order

FACT_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("date_key", IntegerType(), False),
    StructField("order_date", DateType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("order_unit_price", DecimalType(18, 2), False),
    StructField("order_status", StringType(), False),
    StructField("is_deleted", BooleanType(), False),
    StructField("order_amount", DecimalType(38, 2), False),
    StructField("revenue_amount", DecimalType(38, 2), False),
    StructField("units_sold", LongType(), False),
    StructField("_created_at", TimestampType(), False),
    StructField("_updated_at", TimestampType(), False),
])


# Shared aggregation schema factory

def build_revenue_aggregation_schema(key_name, key_type):
    """Build a revenue aggregation schema for the specified grain."""

    return StructType([
        StructField(key_name, key_type, False),
        StructField("total_order_count", LongType(), False),
        StructField("active_order_count", LongType(), False),
        StructField("deleted_order_count", LongType(), False),
        StructField("revenue_order_count", LongType(), False),
        StructField("units_sold", LongType(), False),
        StructField("total_revenue", DecimalType(38, 2), False),
        StructField("average_order_value", DecimalType(38, 2), True),
    ])


# Revenue aggregation contracts

AGG_DAILY_REVENUE_SCHEMA = build_revenue_aggregation_schema(
    "order_date",
    DateType(),
)

AGG_MONTHLY_REVENUE_SCHEMA = build_revenue_aggregation_schema(
    "month_start_date",
    DateType(),
)

AGG_PRODUCT_REVENUE_SCHEMA = build_revenue_aggregation_schema(
    "product_id",
    StringType(),
)

AGG_CUSTOMER_REVENUE_SCHEMA = build_revenue_aggregation_schema(
    "customer_id",
    StringType(),
)


# Gold publication metadata

GOLD_PUBLICATION_SCHEMA = StructType([
    StructField("batch_id", StringType(), False),
    StructField("model_version", StringType(), False),
    StructField(
        "source_versions",
        MapType(StringType(), LongType(), False),
        False,
    ),
    StructField(
        "starting_gold_versions",
        MapType(StringType(), LongType(), False),
        False,
    ),
    StructField(
        "published_versions",
        MapType(StringType(), LongType(), False),
        True,
    ),
    StructField("status", StringType(), False),
    StructField("prepared_at", TimestampType(), False),
    StructField("published_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), False),
])


# Gold table schema registry

GOLD_TABLE_SCHEMAS = {
    "dim_customer": DIM_CUSTOMER_SCHEMA,
    "dim_product": DIM_PRODUCT_SCHEMA,
    "dim_date": DIM_DATE_SCHEMA,
    "fact_orders": FACT_ORDERS_SCHEMA,
    "agg_daily_revenue": AGG_DAILY_REVENUE_SCHEMA,
    "agg_monthly_revenue": AGG_MONTHLY_REVENUE_SCHEMA,
    "agg_product_revenue": AGG_PRODUCT_REVENUE_SCHEMA,
    "agg_customer_revenue": AGG_CUSTOMER_REVENUE_SCHEMA,
}


# Gold logical-key registry

GOLD_TABLE_KEYS = {
    "dim_customer": "customer_id",
    "dim_product": "product_id",
    "dim_date": "date_key",
    "fact_orders": "order_id",
    "agg_daily_revenue": "order_date",
    "agg_monthly_revenue": "month_start_date",
    "agg_product_revenue": "product_id",
    "agg_customer_revenue": "customer_id",
}