# ============================================================
# Step 34.3 — CDC Event Hashing and Conflict Detection
#
# Purpose:
# - Generate deterministic CDC event hashes.
# - Detect conflicting event identities.
# - Detect conflicting event ordering.
# - Identify exact and equivalent duplicate events.
# ============================================================

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.bronze_schemas import ORDER_CDC_SCHEMA


ORDERING_COLUMNS = [
    "order_id",
    "event_sequence",
    "event_timestamp",
]

PAYLOAD_COLUMNS = [
    "customer_id",
    "product_id",
    "order_date",
    "quantity",
    "unit_price",
    "order_status",
    "updated_at",
]


def add_event_hash(df: DataFrame) -> DataFrame:
    semantic_columns = []

    for field in ORDER_CDC_SCHEMA.fields:
        name = field.name

        if name == "event_id":
            continue

        column = F.col(name)

        if name in PAYLOAD_COLUMNS:
            column = F.when(
                F.col("operation") == "D",
                F.lit(None).cast(field.dataType),
            ).otherwise(column)

        semantic_columns.append(column.alias(name))

    return df.withColumn(
        "_event_hash",
        F.sha2(
            F.to_json(
                F.struct(*semantic_columns),
                options={
                    "ignoreNullFields": "false",
                    "timeZone": "UTC",
                    "timestampFormat":
                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
                },
            ),
            256,
        ),
    )


def detect_conflicts(df: DataFrame) -> DataFrame:
    identity_conflicts = (
        df.groupBy("event_id")
        .agg(
            F.countDistinct("_event_hash")
            .alias("_identity_count")
        )
        .filter(F.col("_identity_count") > 1)
        .select("event_id")
        .withColumn("_identity_conflict", F.lit(True))
    )

    ordering_conflicts = (
        df.groupBy(*ORDERING_COLUMNS)
        .agg(
            F.countDistinct("_event_hash")
            .alias("_ordering_count")
        )
        .filter(F.col("_ordering_count") > 1)
        .select(*ORDERING_COLUMNS)
        .withColumn("_ordering_conflict", F.lit(True))
    )

    return (
        df.join(
            identity_conflicts,
            on="event_id",
            how="left",
        )
        .join(
            ordering_conflicts,
            on=ORDERING_COLUMNS,
            how="left",
        )
        .withColumn(
            "_dq_errors",
            F.concat(
                F.col("_dq_errors"),
                F.filter(
                    F.array(
                        F.when(
                            F.col("_identity_conflict"),
                            F.lit("EVENT_ID_CONFLICT"),
                        ),
                        F.when(
                            F.col("_ordering_conflict"),
                            F.lit("EVENT_ORDERING_CONFLICT"),
                        ),
                    ),
                    lambda error: error.isNotNull(),
                ),
            ),
        )
        .drop(
            "_identity_conflict",
            "_ordering_conflict",
        )
    )


# ============================================================
# Step 34.7.1 — Deterministic Duplicate Classification
# Purpose: Select one representative per semantic event,
# including records with identical source-file ordering.
# ============================================================

def classify_duplicates(df: DataFrame) -> DataFrame:

    raw_payload = F.to_json(
        F.struct(
            *[
                F.col(field.name)
                for field in ORDER_CDC_SCHEMA.fields
            ]
        ),
        options={
            "ignoreNullFields": "false",
            "timeZone": "UTC",
            "timestampFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
        },
    )

    identity_window = (
        Window.partitionBy("event_id", "_event_hash")
        .orderBy("_source_file", raw_payload)
    )

    semantic_window = Window.partitionBy("_event_hash")

    return (
        df.withColumn(
            "_identity_rank",
            F.row_number().over(identity_window),
        )
        .withColumn(
            "_canonical_event_id",
            F.min("event_id").over(semantic_window),
        )
        .withColumn(
            "_duplicate_status",
            F.when(
                F.col("_identity_rank") > 1,
                F.lit("EXACT_DUPLICATE"),
            )
            .when(
                F.col("event_id") != F.col("_canonical_event_id"),
                F.lit("EQUIVALENT_DUPLICATE"),
            )
            .otherwise(F.lit("UNIQUE")),
        )
        .drop("_identity_rank", "_canonical_event_id")
    )

# ============================================================
# Step 34.5 — Historical CDC Conflict Detection
#
# Purpose:
# - Detect previously processed CDC events.
# - Identify cross-batch identity and ordering conflicts.
# - Preserve existing terminal ledger outcomes.
# ============================================================

def compare_with_event_ledger(
    df: DataFrame,
    ledger: DataFrame,
) -> DataFrame:

    historical_identities = ledger.select(
        "event_id",
        F.col("event_hash").alias("_ledger_event_hash"),
        F.col("status").alias("_ledger_status"),
    )

    historical_ordering = (
        ledger.groupBy(*ORDERING_COLUMNS)
        .agg(
            F.min("event_hash").alias("_min_ledger_hash"),
            F.max("event_hash").alias("_max_ledger_hash"),
        )
    )

    compared = (
        df.join(
            historical_identities,
            on="event_id",
            how="left",
        )
        .join(
            historical_ordering,
            on=ORDERING_COLUMNS,
            how="left",
        )
    )

    known_identity = F.col("_ledger_event_hash").isNotNull()

    known_ordering = F.col("_min_ledger_hash").isNotNull()

    exact_replay = (
        known_identity
        & (F.col("_event_hash") == F.col("_ledger_event_hash"))
    )

    identity_conflict = (
        known_identity
        & (F.col("_event_hash") != F.col("_ledger_event_hash"))
    )

    ordering_conflict = (
        known_ordering
        & (
            (F.col("_event_hash") != F.col("_min_ledger_hash"))
            | (F.col("_event_hash") != F.col("_max_ledger_hash"))
        )
        & ~exact_replay
    )

    equivalent_replay = (
        ~known_identity
        & known_ordering
        & (F.col("_event_hash") == F.col("_min_ledger_hash"))
        & (F.col("_event_hash") == F.col("_max_ledger_hash"))
    )

    return (
        compared.withColumn(
            "_dq_errors",
            F.concat(
                F.col("_dq_errors"),
                F.filter(
                    F.array(
                        F.when(
                            identity_conflict,
                            F.lit("EVENT_ID_CONFLICT"),
                        ),
                        F.when(
                            ordering_conflict,
                            F.lit("EVENT_ORDERING_CONFLICT"),
                        ),
                    ),
                    lambda error: error.isNotNull(),
                ),
            ),
        )
        .withColumn(
            "_historical_status",
            F.when(
                exact_replay,
                F.lit("EXACT_REPLAY"),
            )
            .when(
                identity_conflict | ordering_conflict,
                F.lit("CONFLICT"),
            )
            .when(
                equivalent_replay,
                F.lit("EQUIVALENT_REPLAY"),
            )
            .otherwise(F.lit("NEW")),
        )
        .drop(
            "_ledger_event_hash",
            "_min_ledger_hash",
            "_max_ledger_hash",
        )
    )

# ============================================================
# Step 34.7.2 — Consolidated CDC Batch Classification
# Purpose: Prevent invalid and conflicting events from
# entering duplicate classification and state processing.
# ============================================================

def classify_batch_events(df: DataFrame) -> DataFrame:

    checked = detect_conflicts(df)

    semantic_window = Window.partitionBy("_event_hash")

    has_conflict = (
        F.array_contains("_dq_errors", "EVENT_ID_CONFLICT")
        | F.array_contains("_dq_errors", "EVENT_ORDERING_CONFLICT")
    )

    checked = (
        checked.withColumn(
            "_related_conflict",
            F.max(
                has_conflict.cast("int")
            ).over(semantic_window),
        )
        .withColumn(
            "_dq_errors",
            F.when(
                (F.size("_dq_errors") == 0)
                & (F.col("_related_conflict") == 1),
                F.array(F.lit("RELATED_EVENT_CONFLICT")),
            ).otherwise(F.col("_dq_errors")),
        )
        .drop("_related_conflict")
    )

    eligible = checked.filter(
        F.size("_dq_errors") == 0
    )

    rejected = checked.filter(
        F.size("_dq_errors") > 0
    ).withColumn(
        "_duplicate_status",
        F.lit("NOT_ELIGIBLE"),
    )

    return classify_duplicates(eligible).unionByName(rejected)