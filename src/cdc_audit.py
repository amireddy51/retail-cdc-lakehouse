# ============================================================
# Step 36.5.1 — Recovery-Safe CDC Audit Persistence
#
# Purpose:
# - Persist canonical event ledger outcomes.
# - Reuse the existing rejection persistence framework.
# - Prevent changes to existing terminal outcomes.
# - Support idempotent recovery and audit reconciliation.
# ============================================================

from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.silver_rejections import persist_rejections


def prepare_audit_records(
    intent: DataFrame,
    target: DataFrame,
    record_type: str,
    payload_column: str,
    key: str,
    batch_id: str,
) -> tuple[DataFrame, int]:

    records = intent.filter(
        F.col("record_type") == record_type
    )

    invalid = (
        F.col(payload_column).isNull()
        | F.col("record_key").isNull()
        | ~F.col("record_key").eqNullSafe(
            F.col(f"{payload_column}.{key}")
        )
        | ~F.col(
            f"{payload_column}.batch_id"
        ).eqNullSafe(F.lit(batch_id))
    )

    # Enforce the existing target schema contract.

    for field in target.schema.fields:

        if not field.nullable:
            invalid = invalid | F.col(
                f"{payload_column}.{field.name}"
            ).isNull()

    metrics = records.agg(
        F.count("*").alias("record_count"),
        F.countDistinct("record_key").alias("unique_count"),
        F.count(
            F.when(invalid, 1)
        ).alias("invalid_count"),
    ).first().asDict()

    if (
        metrics["record_count"] != metrics["unique_count"]
        or metrics["invalid_count"] != 0
    ):
        raise ValueError(
            f"Invalid persisted {record_type} intent: "
            f"{metrics}"
        )

    prepared = records.select(
        f"{payload_column}.*"
    ).select(*target.columns)

    source_signature = [
        (field.name, field.dataType.simpleString())
        for field in prepared.schema.fields
    ]

    target_signature = [
        (field.name, field.dataType.simpleString())
        for field in target.schema.fields
    ]

    if source_signature != target_signature:
        raise ValueError(
            f"Audit schema mismatch: {record_type}"
        )

    return prepared, metrics["record_count"]


def inspect_audit_state(
    source: DataFrame,
    target: DataFrame,
    key: str,
    expected_count: int,
) -> dict:

    if expected_count == 0:
        return {
            "planned_count": 0,
            "existing_count": 0,
            "pending_count": 0,
            "conflict_count": 0,
        }

    compared = source.alias("source").join(
        target.alias("target"),
        F.col(f"source.{key}")
        == F.col(f"target.{key}"),
        how="left",
    )

    exists = F.col(f"target.{key}").isNotNull()

    matches = F.lit(True)

    for name in source.columns:

        matches = matches & F.col(
            f"source.`{name}`"
        ).eqNullSafe(
            F.col(f"target.`{name}`")
        )

    metrics = compared.agg(
        F.count("*").alias("planned_count"),

        F.count(
            F.when(exists & matches, 1)
        ).alias("existing_count"),

        F.count(
            F.when(~exists, 1)
        ).alias("pending_count"),

        F.count(
            F.when(exists & ~matches, 1)
        ).alias("conflict_count"),

    ).first().asDict()

    if metrics["planned_count"] != expected_count:
        raise RuntimeError(
            f"Audit target key integrity violation: {key}"
        )

    if metrics["conflict_count"] > 0:
        raise RuntimeError(
            f"Conflicting persisted audit state: {key}. "
            "Existing audit records must not be overwritten."
        )

    return metrics


def persist_event_ledger(
    spark: SparkSession,
    events: DataFrame,
    target_table: str,
) -> None:

    columns = events.columns

    insert_columns = ", ".join(
        f"`{name}`"
        for name in columns
    )

    insert_values = ", ".join(
        f"source.`{name}`"
        for name in columns
    )

    view_name = f"_cdc_ledger_{uuid4().hex}"

    events.createOrReplaceTempView(view_name)

    try:

        spark.sql(f"""
            MERGE INTO {target_table} AS target

            USING {view_name} AS source

            ON target.event_id = source.event_id

            WHEN NOT MATCHED THEN INSERT (
                {insert_columns}
            )
            VALUES (
                {insert_values}
            )
        """)

    finally:

        spark.catalog.dropTempView(view_name)


def persist_cdc_audit(
    spark: SparkSession,
    intent_table: str,
    ledger_table: str,
    rejection_table: str,
    batch_id: str,
) -> dict:

    intent = spark.table(intent_table).filter(
        F.col("batch_id") == batch_id
    )

    # Audit writes require verified business-state application.

    headers = (
        intent.filter(
            F.col("record_type") == "HEADER"
        )
        .select("status")
        .limit(2)
        .collect()
    )

    if len(headers) != 1:
        raise RuntimeError(
            "Expected exactly one CDC recovery header."
        )

    if headers[0]["status"] != "APPLIED":
        raise RuntimeError(
            "CDC batch must be in APPLIED status."
        )

    # Prepare both audit datasets from durable intent.

    events, event_count = prepare_audit_records(
        intent=intent,
        target=spark.table(ledger_table),
        record_type="EVENT",
        payload_column="event_outcome",
        key="event_id",
        batch_id=batch_id,
    )

    rejections, rejection_count = prepare_audit_records(
        intent=intent,
        target=spark.table(rejection_table),
        record_type="REJECTION",
        payload_column="rejection_record",
        key="rejection_id",
        batch_id=batch_id,
    )

    # Verify both targets before modifying either target.

    ledger_before = inspect_audit_state(
        events,
        spark.table(ledger_table),
        "event_id",
        event_count,
    )

    rejection_before = inspect_audit_state(
        rejections,
        spark.table(rejection_table),
        "rejection_id",
        rejection_count,
    )

    # Insert only missing records.

    if ledger_before["pending_count"] > 0:

        persist_event_ledger(
            spark,
            events,
            ledger_table,
        )

    if rejection_before["pending_count"] > 0:

        persist_rejections(
            spark,
            rejections,
            rejection_table,
        )

    # Verify committed audit records against durable intent.

    ledger_after = inspect_audit_state(
        events,
        spark.table(ledger_table),
        "event_id",
        event_count,
    )

    rejection_after = inspect_audit_state(
        rejections,
        spark.table(rejection_table),
        "rejection_id",
        rejection_count,
    )

    if (
        ledger_after["existing_count"] != event_count
        or rejection_after["existing_count"]
        != rejection_count
        or ledger_after["pending_count"] != 0
        or rejection_after["pending_count"] != 0
    ):
        raise RuntimeError(
            "CDC audit reconciliation failed."
        )

    return {
        "planned_ledger_records": event_count,
        "existing_ledger_records":
            ledger_before["existing_count"],
        "inserted_ledger_records":
            ledger_before["pending_count"],
        "verified_ledger_records":
            ledger_after["existing_count"],

        "planned_rejection_records": rejection_count,
        "existing_rejection_records":
            rejection_before["existing_count"],
        "inserted_rejection_records":
            rejection_before["pending_count"],
        "verified_rejection_records":
            rejection_after["existing_count"],
    }