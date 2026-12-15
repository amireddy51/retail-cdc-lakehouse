# Step 44.1 — Gold Order Fact Transformation
# Purpose: Derive order-level financial and analytical measures.

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


MONEY_TYPE = DecimalType(38, 2)


def build_fact_orders(orders: DataFrame) -> DataFrame:
    """Build order fact business attributes from validated Silver orders."""

    revenue_eligible = (
        (F.col("order_status") == F.lit("COMPLETED"))
        & (~F.col("is_deleted"))
    )

    order_amount = (
        F.col("quantity") * F.col("unit_price")
    ).cast(MONEY_TYPE)

    zero_amount = F.lit(0).cast(MONEY_TYPE)

    return orders.select(
        F.col("order_id"),

        F.col("customer_id"),

        F.col("product_id"),

        F.date_format("order_date", "yyyyMMdd")
        .cast("int").alias("date_key"),

        F.col("order_date"),

        F.col("quantity"),

        F.col("unit_price").alias("order_unit_price"),

        F.col("order_status"),

        F.col("is_deleted"),

        order_amount.alias("order_amount"),

        F.when(
            revenue_eligible,
            order_amount,
        ).otherwise(
            zero_amount
        ).alias("revenue_amount"),

        F.when(
            revenue_eligible,
            F.col("quantity").cast("long"),
        ).otherwise(
            F.lit(0).cast("long")
        ).alias("units_sold"),
    )