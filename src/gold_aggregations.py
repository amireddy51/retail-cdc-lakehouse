# Step 45.1 — Gold Revenue Aggregation Framework
# Purpose: Generate consistent financial measures across reporting grains.

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.gold_facts import MONEY_TYPE


def calculate_average_order_value():
    """Calculate average revenue using exact half-up cent rounding."""

    revenue = F.col("total_revenue")

    order_count = F.when(
        F.col("revenue_order_count") > 0,
        F.col("revenue_order_count").cast(DecimalType(19, 0)),
    )

    cent = F.lit(Decimal("0.01"))

    # Determine the revenue represented by one cent per order.

    cent_divisor = order_count * cent

    # Remove the remainder before division to avoid double rounding.

    remainder = revenue % cent_divisor

    base_average = (
        (revenue - remainder) / order_count
    ).cast(MONEY_TYPE)

    rounding_increment = F.when(
        remainder * F.lit(2) >= cent_divisor,
        cent,
    ).otherwise(
        F.lit(Decimal("0.00"))
    )

    return F.when(
        F.col("revenue_order_count") == 0,
        F.lit(None).cast(MONEY_TYPE),
    ).otherwise(
        (base_average + rounding_increment).cast(MONEY_TYPE)
    )


def aggregate_revenue(
    facts: DataFrame,
    group_key: str,
) -> DataFrame:
    """Calculate common revenue metrics at the requested reporting grain."""

    active_order = ~F.col("is_deleted")

    deleted_order = F.col("is_deleted")

    revenue_eligible = (
        active_order
        & (F.col("order_status") == F.lit("COMPLETED"))
    )

    aggregated = facts.groupBy(group_key).agg(

        F.count("*").alias("total_order_count"),

        F.count(
            F.when(active_order, F.lit(1))
        ).alias("active_order_count"),

        F.count(
            F.when(deleted_order, F.lit(1))
        ).alias("deleted_order_count"),

        F.count(
            F.when(revenue_eligible, F.lit(1))
        ).alias("revenue_order_count"),

        F.try_sum("units_sold").alias("units_sold"),

        F.try_sum("revenue_amount")
        .cast(MONEY_TYPE)
        .alias("total_revenue"),
    )

    # Fail explicitly when aggregate values exceed supported precision.
    # Fact inputs must satisfy their required non-null contracts.

    aggregated = (
        aggregated

        .withColumn(
            "units_sold",
            F.when(
                F.col("units_sold").isNull(),
                F.raise_error(
                    F.lit("Gold aggregation units_sold overflow")
                ),
            ).otherwise(
                F.col("units_sold")
            ),
        )

        .withColumn(
            "total_revenue",
            F.when(
                F.col("total_revenue").isNull(),
                F.raise_error(
                    F.lit("Gold aggregation total_revenue overflow")
                ),
            ).otherwise(
                F.col("total_revenue")
            ),
        )
    )

    return aggregated.withColumn(
        "average_order_value",
        calculate_average_order_value(),
    )


def build_revenue_aggregations(
    facts: DataFrame,
) -> dict[str, DataFrame]:
    """Build all four Gold revenue aggregation datasets."""

    monthly_facts = facts.withColumn(
        "month_start_date",
        F.trunc("order_date", "month"),
    )

    return {
        "agg_daily_revenue": aggregate_revenue(
            facts,
            "order_date",
        ),

        "agg_monthly_revenue": aggregate_revenue(
            monthly_facts,
            "month_start_date",
        ),

        "agg_product_revenue": aggregate_revenue(
            facts,
            "product_id",
        ),

        "agg_customer_revenue": aggregate_revenue(
            facts,
            "customer_id",
        ),
    }