# Step 46.1 — Gold Data Quality Validation
# Purpose: Enforce schema contracts, logical keys and referential integrity.

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold_schemas import (
    GOLD_TABLE_SCHEMAS,
    GOLD_TABLE_KEYS,
)

from src.silver_quality import assert_unique_key


def validate_gold_table(
    df: DataFrame,
    table_name: str,
    *,
    business_only: bool = False,
) -> None:
    """Validate a Gold dataset against its registered contract."""

    schema = GOLD_TABLE_SCHEMAS[table_name]
    key = GOLD_TABLE_KEYS[table_name]

    expected_fields = [
        field
        for field in schema.fields
        if not (
            business_only
            and field.name in ("_created_at", "_updated_at")
        )
    ]

    expected_signature = [
        (field.name, field.dataType)
        for field in expected_fields
    ]

    actual_signature = [
        (field.name, field.dataType)
        for field in df.schema.fields
    ]

    if actual_signature != expected_signature:
        raise ValueError(
            f"Gold schema contract violation: {table_name}"
        )

    # Reuse existing business-key validation.

    try:
        assert_unique_key(df, key)

    except ValueError as exc:
        raise ValueError(
            f"Gold business-key integrity violation: "
            f"{table_name}.{key}"
        ) from exc

    # Validate required fields in one distributed check.
    # The logical key is already validated above.

    required_columns = [
        field.name
        for field in expected_fields
        if not field.nullable and field.name != key
    ]

    if required_columns:

        invalid_condition = reduce(
            or_,
            [
                F.col(column).isNull()
                for column in required_columns
            ],
        )

        if df.filter(invalid_condition).limit(1).count() > 0:
            raise ValueError(
                f"Gold mandatory-field violation: {table_name}"
            )


def validate_gold_references(
    facts: DataFrame,
    customers: DataFrame,
    products: DataFrame,
    dates: DataFrame,
) -> None:
    """Validate fact-to-dimension relationships."""

    references = (
        (
            "customer",
            customers.select("customer_id"),
            ["customer_id"],
        ),
        (
            "product",
            products.select("product_id"),
            ["product_id"],
        ),
        (
            "date",
            dates.select(
                "date_key",
                F.col("full_date").alias("order_date"),
            ),
            ["date_key", "order_date"],
        ),
    )

    for dimension_name, dimension, keys in references:

        missing_reference = facts.join(
            dimension,
            on=keys,
            how="left_anti",
        )

        if missing_reference.limit(1).count() > 0:
            raise ValueError(
                f"Gold referential integrity violation: "
                f"{dimension_name}"
            )

# Step 46.2 — Gold Financial Reconciliation
# Purpose: Block publication when analytical results differ from expected state.

from src.gold_dimensions import (
    build_dim_customer,
    build_dim_product,
    build_dim_date,
)

from src.gold_facts import build_fact_orders

from src.gold_aggregations import build_revenue_aggregations


def assert_records_match(
    expected: DataFrame,
    actual: DataFrame,
    table_name: str,
) -> None:
    """Verify exact record parity, including duplicate occurrences."""

    columns = expected.columns

    actual = actual.select(*columns)

    differences = (
        expected.exceptAll(actual)
        .unionByName(actual.exceptAll(expected))
    )

    if differences.limit(1).count() > 0:
        raise ValueError(
            f"Gold reconciliation mismatch: {table_name}"
        )


def validate_gold_reconciliation(
    silver_customers: DataFrame,
    silver_products: DataFrame,
    silver_orders: DataFrame,
    starting_dates: DataFrame,
    gold_tables: dict[str, DataFrame],
) -> None:
    """Validate complete Gold outputs before publication."""

    # Validate the complete Gold table inventory.

    if set(gold_tables) != set(GOLD_TABLE_SCHEMAS):
        raise ValueError("Gold table inventory mismatch")

    # Validate structural contracts and logical keys.

    for table_name, dataframe in gold_tables.items():

        validate_gold_table(
            dataframe,
            table_name,
        )

    facts = gold_tables["fact_orders"]

    # Validate fact-to-dimension relationships.

    validate_gold_references(
        facts=facts,
        customers=gold_tables["dim_customer"],
        products=gold_tables["dim_product"],
        dates=gold_tables["dim_date"],
    )

    # Reconstruct expected calendar coverage while
    # preserving previously generated calendar records.

    required_dates = build_dim_date(silver_orders)

    expected_dates = (
        starting_dates
        .select(*required_dates.columns)
        .unionByName(required_dates)
        .distinct()
    )

    # Reconcile dimensions and fact against pinned Silver inputs.

    expected_tables = {
        "dim_customer": build_dim_customer(silver_customers),
        "dim_product": build_dim_product(silver_products),
        "dim_date": expected_dates,
        "fact_orders": build_fact_orders(silver_orders),
    }

    for table_name, expected in expected_tables.items():

        assert_records_match(
            expected=expected,
            actual=gold_tables[table_name],
            table_name=table_name,
        )

    # Reconcile every reporting group against the verified fact state.

    expected_aggregations = build_revenue_aggregations(facts)

    for table_name, expected in expected_aggregations.items():

        assert_records_match(
            expected=expected,
            actual=gold_tables[table_name],
            table_name=table_name,
        )