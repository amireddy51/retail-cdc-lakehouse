# ============================================================
# Phase 3 — Silver Layer Implementation
# Step 10 — Persistent Rejection Handling
#
# Purpose:
# - Capture rejected records with validation reason codes.
# - Generate deterministic rejection identifiers.
# - Preserve source lineage and rejected payloads.
# - Prevent duplicate rejection entries during retries.
# ============================================================

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_rejections(
    df: DataFrame,
    dataset: str,
    key_column: str,
    batch_id: str,
    payload_columns: list[str],
) -> DataFrame:
    """Build deterministic rejection records."""

    event_id = (
        F.col("event_id")
        if "event_id" in df.columns
        else F.lit(None).cast("string")
    )

    rejected = (
        df.filter(F.size("_dq_errors") > 0)
        .select(
            F.lit(dataset).alias("dataset"),
            F.col("_source_file").alias("source_file"),
            F.col(key_column).alias("record_key"),
            event_id.alias("event_id"),
            F.explode("_dq_errors").alias("reason_code"),
            F.to_json(
                F.struct(*[
                    F.col(name) for name in payload_columns
                ]),
                options={
                    "ignoreNullFields": "false",
                    "timeZone": "UTC",
                    "timestampFormat":
                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
                },
            ).alias("record_payload"),
            F.lit(batch_id).alias("batch_id"),
        )
    )

    identity_columns = [
        "dataset",
        "source_file",
        "record_key",
        "event_id",
        "reason_code",
        "record_payload",
        "batch_id",
    ]

    return (
        rejected
        .withColumn(
            "rejection_id",
            F.sha2(
                F.to_json(
                    F.struct(*[
                        F.col(name)
                        for name in identity_columns
                    ]),
                    options={"ignoreNullFields": "false"},
                ),
                256,
            ),
        )
        .dropDuplicates(["rejection_id"])
        .withColumn("rejected_at", F.current_timestamp())
        .select(
            "rejection_id",
            "dataset",
            "source_file",
            "record_key",
            "event_id",
            "reason_code",
            "record_payload",
            "batch_id",
            "rejected_at",
        )
    )


def persist_rejections(
    spark: SparkSession,
    rejections: DataFrame,
    target_table: str,
) -> None:
    """Insert rejection records without duplicating retries."""

    view_name = "_silver_rejections"

    rejections.createOrReplaceTempView(view_name)

    try:
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING {view_name} AS source
            ON target.rejection_id = source.rejection_id

            WHEN NOT MATCHED THEN INSERT (
                rejection_id,
                dataset,
                source_file,
                record_key,
                event_id,
                reason_code,
                record_payload,
                batch_id,
                rejected_at
            )
            VALUES (
                source.rejection_id,
                source.dataset,
                source.source_file,
                source.record_key,
                source.event_id,
                source.reason_code,
                source.record_payload,
                source.batch_id,
                source.rejected_at
            )
        """)
    finally:
        spark.catalog.dropTempView(view_name)