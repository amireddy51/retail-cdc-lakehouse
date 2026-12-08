# ============================================================
# Step 36.4.1 — Durable CDC Recovery Intent
#
# Purpose:
# - Persist starting and final order states.
# - Prepare canonical event ledger outcomes.
# - Prepare deterministic rejection records.
# - Reconcile CDC processing metrics.
# - Commit the recovery plan before modifying Silver.
# ============================================================

from datetime import datetime

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.bronze_schemas import ORDER_CDC_SCHEMA
from src.silver_schemas import SILVER_ORDER_SCHEMA
from src.silver_transformations import prepare_silver_records
from src.silver_validation import invalid_identifier
from src.silver_rejections import build_rejections


OUTCOME_METRICS = {
    "APPLIED": "accepted_count",
    "REJECTED": "rejected_count",
    "DUPLICATE": "duplicate_count",
    "STALE": "stale_count",
}


def prepare_order_intent(
    final_states: DataFrame,
    current_orders: DataFrame,
    prepared_at: datetime,
) -> DataFrame:

    columns = SILVER_ORDER_SCHEMA.fieldNames()

    starting_states = current_orders.select(
        "order_id",
        F.struct(*columns).alias("starting_order_state"),
    )

    prepared = (
        prepare_silver_records(
            final_states,
            SILVER_ORDER_SCHEMA,
        )
        .join(
            starting_states,
            on="order_id",
            how="left",
        )
        .withColumn(
            "_created_at",
            F.coalesce(
                F.col("starting_order_state._created_at"),
                F.lit(prepared_at),
            ),
        )
        .withColumn(
            "_updated_at",
            F.lit(prepared_at),
        )
    )

    return prepared.select(
        F.lit("ORDER").alias("record_type"),
        F.col("order_id").alias("record_key"),
        "starting_order_state",
        F.struct(*columns).alias("final_order_state"),
    )


def prepare_event_intent(
    outcomes: DataFrame,
    batch_id: str,
    prepared_at: datetime,
) -> DataFrame:

    # Do not select arbitrary canonical content for
    # an event ID associated with multiple fingerprints.

    unambiguous_ids = (
        outcomes.groupBy("event_id")
        .agg(
            F.countDistinct("_event_hash")
            .alias("_hash_count")
        )
        .filter(F.col("_hash_count") == 1)
        .select("event_id")
    )

    valid_metadata = (
        ~invalid_identifier("event_id")
        & ~invalid_identifier("order_id")
        & F.col("operation").isin("I", "U", "D")
        & (F.col("event_sequence") >= 0)
        & F.col("event_timestamp").isNotNull()
        & F.col("_event_hash").isNotNull()
    )

    eligible = (
        outcomes.filter(
            valid_metadata
            & F.col("_ledger_status").isNull()
        )
        .join(
            unambiguous_ids,
            on="event_id",
            how="inner",
        )
    )

    # Prefer the representative outcome over duplicate
    # occurrences of the same logical event.

    event_window = Window.partitionBy("event_id").orderBy(
        F.when(
            F.col("_outcome_status") == "DUPLICATE",
            1,
        ).otherwise(0),
        F.when(
            F.col("_duplicate_status") == "EXACT_DUPLICATE",
            1,
        ).otherwise(0),
        "_outcome_status",
        "_outcome_reason",
        "_source_file",
    )

    canonical = (
        eligible.withColumn(
            "_event_rank",
            F.row_number().over(event_window),
        )
        .filter(F.col("_event_rank") == 1)
        .select(
            "event_id",
            "order_id",
            "event_sequence",
            "event_timestamp",
            "operation",
            F.col("_event_hash").alias("event_hash"),
            F.lit(batch_id).alias("batch_id"),
            F.col("_outcome_status").alias("status"),
            F.col("_outcome_reason").alias("reason_code"),
            F.lit(prepared_at).alias("processed_at"),
        )
    )

    return canonical.select(
        F.lit("EVENT").alias("record_type"),
        F.col("event_id").alias("record_key"),
        F.struct(*canonical.columns).alias("event_outcome"),
    )


def prepare_rejection_intent(
    outcomes: DataFrame,
    batch_id: str,
    prepared_at: datetime,
) -> DataFrame:

    rejections = build_rejections(
        df=outcomes.filter(
            F.col("_outcome_status") == "REJECTED"
        ),
        dataset="orders_cdc",
        key_column="order_id",
        batch_id=batch_id,
        payload_columns=ORDER_CDC_SCHEMA.fieldNames(),
    ).withColumn(
        "rejected_at",
        F.lit(prepared_at),
    )

    return rejections.select(
        F.lit("REJECTION").alias("record_type"),
        F.col("rejection_id").alias("record_key"),
        F.struct(*rejections.columns).alias("rejection_record"),
    )


def persist_cdc_intent(
    spark: SparkSession,
    intent_table: str,
    batch_id: str,
    input_manifest: list[dict],
    starting_versions: dict[str, int],
    outcomes: DataFrame,
    final_states: DataFrame,
    current_orders: DataFrame,
    prepared_at: datetime,
) -> DataFrame:

    existing = spark.table(intent_table)

    # Prevent duplicate preparation and overlapping
    # incomplete CDC batches.

    blocking_records = existing.filter(
        (F.col("batch_id") == batch_id)
        | (
            (F.col("record_type") == "HEADER")
            & (
                F.col("status").isNull()
                | (F.col("status") != "COMPLETED")
            )
        )
    ).limit(1).count()

    if blocking_records:
        raise RuntimeError(
            "Existing or incomplete CDC intent detected. "
            "Recover the persisted batch before preparing another."
        )

    if not batch_id or not input_manifest or not starting_versions:
        raise ValueError(
            "Batch identity, input manifest and starting "
            "versions are required."
        )

    # Reconcile every incoming event occurrence.

    metrics = outcomes.agg(
        F.count("*").alias("input_count"),
        *[
            F.count(
                F.when(
                    F.col("_outcome_status") == status,
                    1,
                )
            ).alias(metric)
            for status, metric in OUTCOME_METRICS.items()
        ],
    ).first().asDict()

    expected_input = sum(
        item["row_count"]
        for item in input_manifest
    )

    classified_count = sum(
        metrics[name]
        for name in OUTCOME_METRICS.values()
    )

    if (
        metrics["input_count"] != expected_input
        or classified_count != metrics["input_count"]
    ):
        raise ValueError(
            f"CDC reconciliation failed: "
            f"expected={expected_input}, metrics={metrics}"
        )

    # Prepare the batch header using the deployed contract.

    intent_schema = existing.schema

    header_data = {
        "record_type": "HEADER",
        "record_key": "HEADER",
        "input_manifest": input_manifest,
        "starting_versions": starting_versions,
        "batch_metrics": metrics,
        "status": "PREPARED",
    }

    header_schema = StructType([
        intent_schema[name]
        for name in header_data
    ])

    header = spark.createDataFrame(
        [header_data],
        schema=header_schema,
    )

    order_records = prepare_order_intent(
        final_states,
        current_orders,
        prepared_at,
    )

    event_records = prepare_event_intent(
        outcomes,
        batch_id,
        prepared_at,
    )

    rejection_records = prepare_rejection_intent(
        outcomes,
        batch_id,
        prepared_at,
    )

    # Combine all recovery records into one Delta commit.

    intent = (
        header
        .unionByName(
            order_records,
            allowMissingColumns=True,
        )
        .unionByName(
            event_records,
            allowMissingColumns=True,
        )
        .unionByName(
            rejection_records,
            allowMissingColumns=True,
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("created_at", F.lit(prepared_at))
        .withColumn("updated_at", F.lit(prepared_at))
        .select(*intent_schema.fieldNames())
    )

    duplicate_keys = (
        intent.groupBy(
            "batch_id",
            "record_type",
            "record_key",
        )
        .count()
        .filter(
            (F.col("count") > 1)
            | F.col("record_key").isNull()
        )
        .limit(1)
        .count()
    )

    if duplicate_keys:
        raise ValueError(
            "Recovery intent logical-key violation."
        )

    # Atomic, single-table Delta write.

    intent.write.mode("append").saveAsTable(intent_table)

    persisted = spark.table(intent_table).filter(
        F.col("batch_id") == batch_id
    )

    return persisted