# Step 47.1 — Gold Target State Preparation
# Purpose: Prepare deterministic and recovery-safe Gold target states.

from uuid import uuid4
from src.gold_quality import assert_records_match

from datetime import datetime
from functools import reduce
from operator import and_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold_schemas import (
    GOLD_TABLE_SCHEMAS,
    GOLD_TABLE_KEYS,
)

from src.gold_quality import validate_gold_table


def prepare_gold_state(
    business: DataFrame,
    starting: DataFrame,
    table_name: str,
    prepared_at: datetime,
) -> DataFrame:
    """Derive the intended target state from fixed batch snapshots."""

    schema = GOLD_TABLE_SCHEMAS[table_name]
    key = GOLD_TABLE_KEYS[table_name]

    validate_gold_table(
        business,
        table_name,
        business_only=True,
    )

    validate_gold_table(
        starting,
        table_name,
    )

    # Aggregations represent the complete intended reporting state.
    # Obsolete groups will be removed during persistence.

    if table_name.startswith("agg_"):
        return business

    # Compare business attributes using NULL-safe equality.

    business_columns = business.columns

    comparison_columns = [
        column
        for column in business_columns
        if column != key
    ]

    unchanged = reduce(
        and_,
        [
            F.col(f"s.{column}").eqNullSafe(
                F.col(f"t.{column}")
            )
            for column in comparison_columns
        ],
    )

    match_condition = (
        F.col(f"s.{key}") == F.col(f"t.{key}")
    )

    # Date dimension — preserve existing calendar records.

    if table_name == "dim_date":

        conflicting_dates = (
            business.alias("s")
            .join(
                starting.alias("t"),
                match_condition,
                "inner",
            )
            .filter(~unchanged)
        )

        if conflicting_dates.limit(1).count() > 0:
            raise ValueError(
                "Gold calendar state conflict"
            )

        new_dates = business.join(
            starting.select(key),
            on=key,
            how="left_anti",
        )

        return starting.unionByName(new_dates)

    # Customer, product and order records must not
    # disappear unexpectedly from the accepted source state.

    missing_keys = starting.join(
        business.select(key),
        on=key,
        how="left_anti",
    )

    if missing_keys.limit(1).count() > 0:
        raise ValueError(
            f"Unexpected missing Gold source keys: {table_name}"
        )

    # Derive timestamps from the fixed preparation time
    # and the original target snapshot.

    joined = business.alias("s").join(
        starting.alias("t"),
        match_condition,
        "left",
    )

    is_new = F.col(f"t.{key}").isNull()

    batch_timestamp = F.lit(
        prepared_at
    ).cast("timestamp")

    intended = joined.select(
        *[
            F.col(f"s.{column}").alias(column)
            for column in business_columns
        ],

        F.when(
            is_new,
            batch_timestamp,
        ).otherwise(
            F.col("t._created_at")
        ).alias("_created_at"),

        F.when(
            is_new | (~unchanged),
            batch_timestamp,
        ).otherwise(
            F.col("t._updated_at")
        ).alias("_updated_at"),
    )

    return intended.select(*schema.names)

# Step 47.3.1 — Recovery-Safe Gold Delta MERGE
# Purpose: Persist intended Gold states without duplicate business effects.


def merge_gold_table(
    spark,
    target_table: str,
    table_name: str,
    starting: DataFrame,
    intended: DataFrame,
) -> dict:
    """Apply verified Gold state changes and support safe replay."""

    schema = GOLD_TABLE_SCHEMAS[table_name]
    key = GOLD_TABLE_KEYS[table_name]

    columns = schema.names
    is_aggregation = table_name.startswith("agg_")
    is_calendar = table_name == "dim_date"

    # Validate the target identifier.
    # Isolated test schemas are supported.

    identifiers = target_table.split(".")

    if (
        len(identifiers) != 3
        or identifiers[-1] != table_name
        or any(
            not part
            or not part.replace("_", "").isalnum()
            for part in identifiers
        )
    ):
        raise ValueError(
            f"Invalid Gold target identifier: {target_table}"
        )

    quoted_target = ".".join(
        f"`{part}`" for part in identifiers
    )

    current = spark.table(target_table)

    # Protect the persistence boundary.

    validate_gold_table(starting, table_name)
    validate_gold_table(intended, table_name)
    validate_gold_table(current, table_name)

    # Represent absent records as NULL structures.
    # This distinguishes missing rows from nullable attributes.

    def state_projection(df, state_name):

        return df.select(
            F.col(key).alias("_key"),
            F.struct(
                *[F.col(column) for column in columns]
            ).alias(state_name),
        )

    planned = (
        state_projection(starting, "_starting")
        .join(
            state_projection(intended, "_intended"),
            on="_key",
            how="full_outer",
        )
    )

    observed = planned.join(
        state_projection(current, "_current"),
        on="_key",
        how="full_outer",
    )

    matches_starting = F.col("_current").eqNullSafe(
        F.col("_starting")
    )

    matches_intended = F.col("_current").eqNullSafe(
        F.col("_intended")
    )

    planned_change = ~F.col("_starting").eqNullSafe(
        F.col("_intended")
    )

    unexpected_state = ~(
        matches_starting | matches_intended
    )

    invalid_transition = F.lit(False)

    # Physical deletion is permitted only for obsolete
    # analytical aggregation groups.

    if not is_aggregation:

        invalid_transition = (
            F.col("_starting").isNotNull()
            & F.col("_intended").isNull()
        )

    # Existing calendar records are immutable.

    if is_calendar:

        invalid_transition = (
            F.col("_starting").isNotNull()
            & planned_change
        )

    # Preserve creation timestamps for existing entities.

    elif "_created_at" in columns:

        invalid_transition = (
            invalid_transition
            | (
                F.col("_starting").isNotNull()
                & F.col("_intended").isNotNull()
                & ~F.col(
                    "_starting._created_at"
                ).eqNullSafe(
                    F.col("_intended._created_at")
                )
            )
        )

    # Evaluate recovery state and transition validity
    # together in one distributed aggregation.

    metrics = observed.agg(

        F.count(
            F.when(planned_change, 1)
        ).alias("planned_changes"),

        F.count(
            F.when(
                planned_change & matches_intended,
                1,
            )
        ).alias("already_applied"),

        F.count(
            F.when(
                planned_change & matches_starting,
                1,
            )
        ).alias("pending_changes"),

        F.count(
            F.when(unexpected_state, 1)
        ).alias("conflicting_records"),

        F.count(
            F.when(invalid_transition, 1)
        ).alias("invalid_transitions"),

    ).first().asDict()

    if metrics["invalid_transitions"] > 0:

        raise ValueError(
            f"Invalid Gold state transition: {table_name}"
        )

    if metrics["conflicting_records"] > 0:

        raise ValueError(
            f"Unexpected Gold target state: {table_name}"
        )

    # An exact replay requires no additional Delta commit.

    if metrics["pending_changes"] == 0:

        return {
            **metrics,
            "status": "SKIPPED",
        }

    # Include only changed records in the MERGE source.
    # Starting and intended states originate from fixed snapshots.

    changes = planned.filter(planned_change)

    view_name = f"_gold_merge_{uuid4().hex}"

    # Compare every target attribute against its expected
    # starting state before applying a change.

    starting_match_sql = " AND ".join(
        f"(t.`{column}` <=> s._starting.`{column}`)"
        for column in columns
    )

    merge_clauses = []

    # Remove obsolete analytical groups only.

    if is_aggregation:

        merge_clauses.append(
            f"""
            WHEN MATCHED
                AND s._starting IS NOT NULL
                AND s._intended IS NULL
                AND ({starting_match_sql})
            THEN DELETE
            """
        )

    # Date dimension supports inserts only.

    if not is_calendar:

        update_columns = [
            column
            for column in columns
            if column not in (key, "_created_at")
        ]

        update_sql = ",\n".join(
            f"t.`{column}` = s._intended.`{column}`"
            for column in update_columns
        )

        merge_clauses.append(
            f"""
            WHEN MATCHED
                AND s._starting IS NOT NULL
                AND s._intended IS NOT NULL
                AND ({starting_match_sql})
            THEN UPDATE SET
                {update_sql}
            """
        )

    # Insert genuinely new business or analytical records.

    insert_columns = ", ".join(
        f"`{column}`"
        for column in columns
    )

    insert_values = ", ".join(
        f"s._intended.`{column}`"
        for column in columns
    )

    merge_clauses.append(
        f"""
        WHEN NOT MATCHED
            AND s._starting IS NULL
            AND s._intended IS NOT NULL
        THEN INSERT ({insert_columns})
        VALUES ({insert_values})
        """
    )

    clauses_sql = "\n".join(merge_clauses)

    changes.createOrReplaceTempView(view_name)

    try:

        spark.sql(
            f"""
            MERGE INTO {quoted_target} AS t
            USING {view_name} AS s
            ON t.`{key}` = s._key

            {clauses_sql}
            """
        ).collect()

    finally:

        spark.catalog.dropTempView(view_name)

    # Verify complete persisted state, including timestamps
    # and removal of obsolete aggregation groups.

    assert_records_match(
        expected=intended,
        actual=spark.table(target_table),
        table_name=table_name,
    )

    return {
        **metrics,
        "status": "APPLIED",
    }