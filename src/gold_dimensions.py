# Step 42.1 — Gold Dimension Transformations
# Purpose: Transform validated Silver entities into Gold dimensions.

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """Build customer dimension business attributes."""

    return customers.select(
        F.col("customer_id"),
        F.col("customer_name"),
        F.col("city"),
        F.col("state"),
        F.col("created_at").alias("customer_since"),
    )


def build_dim_product(products: DataFrame) -> DataFrame:
    """Build product dimension business attributes."""

    return products.select(
        F.col("product_id"),
        F.col("product_name"),
        F.col("category"),
        F.col("unit_price").alias("current_unit_price"),
        F.col("active_flag"),
    )

# Step 43.1 — Gold Date Dimension Transformation
# Purpose: Generate complete calendar years represented by Silver orders.


def build_dim_date(orders: DataFrame) -> DataFrame:
    """Build calendar records for years represented by orders."""

    order_years = (
        orders
        .select(F.year("order_date").alias("calendar_year"))
        .distinct()
    )

    calendar_dates = order_years.select(
        F.explode(
            F.sequence(
                F.make_date(
                    F.col("calendar_year"),
                    F.lit(1),
                    F.lit(1),
                ),
                F.make_date(
                    F.col("calendar_year"),
                    F.lit(12),
                    F.lit(31),
                ),
                F.expr("INTERVAL 1 DAY"),
            )
        ).alias("full_date")
    )

    iso_weekday = F.weekday("full_date") + F.lit(1)

    return calendar_dates.select(
        F.date_format("full_date", "yyyyMMdd")
        .cast("int").alias("date_key"),

        F.col("full_date"),

        F.year("full_date").alias("year"),

        F.quarter("full_date").alias("quarter"),

        F.month("full_date").alias("month"),

        F.date_format("full_date", "MMMM")
        .alias("month_name"),

        F.date_format("full_date", "yyyy-MM")
        .alias("year_month"),

        F.dayofmonth("full_date").alias("day_of_month"),

        iso_weekday.alias("day_of_week"),

        F.date_format("full_date", "EEEE")
        .alias("day_name"),

        iso_weekday.isin(6, 7).alias("is_weekend"),
    )