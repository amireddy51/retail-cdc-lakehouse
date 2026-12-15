# ============================================================
# Step 36.6.1 — Integrated CDC Execution Controller
#
# Purpose:
# - Coordinate existing CDC processing modules.
# - Manage persistent batch lifecycle transitions.
# - Record execution attempts and operational metrics.
# - Recover incomplete batches without duplicate effects.
# - Preserve completed batch state during replay.
# ============================================================

import logging

from datetime import datetime, timezone
from time import monotonic
from typing import Callable
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.cdc_merge import merge_cdc_orders
from src.cdc_audit import persist_cdc_audit


LOGGER = logging.getLogger(__name__)

STAGE = "SILVER_CDC"

VALID_BATCH_STATUSES = {
    "PREPARED",
    "APPLYING",
    "APPLIED",
    "COMPLETED",
    "FAILED",
}

METRIC_COLUMNS = [
    "input_count",
    "accepted_count",
    "rejected_count",
    "duplicate_count",
    "stale_count",
]


def read_batch_header(
    spark: SparkSession,
    intent_table: str,
    batch_id: str,
):

    batch = spark.table(intent_table).filter(
        F.col("batch_id") == batch_id
    )

    headers = (
        batch.filter(
            F.col("record_type") == "HEADER"
        )
        .select(
            "record_key",
            "status",
            "batch_metrics",
        )
        .limit(2)
        .collect()
    )

    if not headers:

        if batch.limit(1).count():
            raise RuntimeError(
                "CDC intent exists without a batch header."
            )

        return None

    if len(headers) != 1:
        raise RuntimeError(
            "Expected exactly one CDC batch header."
        )

    header = headers[0]

    if (
        header["record_key"] != "HEADER"
        or header["status"] not in VALID_BATCH_STATUSES
        or header["batch_metrics"] is None
    ):
        raise RuntimeError(
            "Invalid persisted CDC batch header."
        )

    metrics = header["batch_metrics"].asDict()

    if any(
        metrics.get(name) is None
        or metrics[name] < 0
        for name in METRIC_COLUMNS
    ):
        raise RuntimeError(
            "Invalid persisted CDC batch metrics."
        )

    if metrics["input_count"] != sum(
        metrics[name]
        for name in METRIC_COLUMNS
        if name != "input_count"
    ):
        raise RuntimeError(
            "Persisted CDC metrics do not reconcile."
        )

    return header


def transition_batch_status(
    spark: SparkSession,
    intent_table: str,
    batch_id: str,
    expected_status: str,
    next_status: str,
) -> None:

    allowed_transitions = {
        "PREPARED": {"APPLYING", "FAILED"},
        "APPLYING": {"APPLIED", "FAILED"},
        "APPLIED": {
            "APPLYING",
            "COMPLETED",
            "FAILED",
        },
        "FAILED": {"APPLYING"},
        "COMPLETED": set(),
    }

    if next_status not in allowed_transitions.get(
        expected_status, set()
    ):
        raise ValueError(
            f"Invalid CDC transition: "
            f"{expected_status} -> {next_status}"
        )

    spark.sql(
        f"""
        UPDATE {intent_table}

        SET status = :next_status,
            updated_at = current_timestamp()

        WHERE batch_id = :batch_id
          AND record_type = 'HEADER'
          AND record_key = 'HEADER'
          AND status = :expected_status
        """,
        args={
            "batch_id": batch_id,
            "expected_status": expected_status,
            "next_status": next_status,
        },
    )

    header = read_batch_header(
        spark,
        intent_table,
        batch_id,
    )

    if (
        header is None
        or header["status"] != next_status
    ):
        raise RuntimeError(
            "CDC lifecycle transition verification failed."
        )


def recover_abandoned_runs(
    spark: SparkSession,
    run_table: str,
    *,
    stage: str = STAGE,
) -> None:

    running = spark.table(run_table).filter(
        (F.col("stage") == stage)
        & (F.col("status") == "RUNNING")
    )

    if not running.limit(1).count():
        return

    # Safe under the controlled single-writer assumption.

    spark.sql(
        f"""
        UPDATE {run_table}

        SET status = 'FAILED',
            completed_at = current_timestamp(),
            error_code = 'INTERRUPTED_RUN',
            error_message =
                'Previous execution ended without completion.'

        WHERE stage = :stage
          AND status = 'RUNNING'
        """,
        args={"stage": stage},
    )


def start_pipeline_run(
    spark: SparkSession,
    run_table: str,
    batch_id: str,
    run_id: str,
    *,
    stage: str = STAGE,
) -> None:

    schema = spark.table(run_table).schema

    record = {
        field.name: None
        for field in schema.fields
    }

    record.update({
        "run_id": run_id,
        "batch_id": batch_id,
        "stage": stage,
        "status": "RUNNING",
        "started_at": datetime.now(timezone.utc),
    })

    spark.createDataFrame(
        [record],
        schema,
    ).write.mode("append").saveAsTable(
        run_table
    )


def finish_pipeline_run(
    spark: SparkSession,
    run_table: str,
    run_id: str,
    status: str,
    metrics: dict | None,
    duration_seconds: float,
    error_code: str | None = None,
    error_message: str | None = None,
    *,
    stage: str = STAGE,
) -> None:

    metrics = metrics or {}

    spark.sql(
        f"""
        UPDATE {run_table}

        SET status = :status,
            completed_at = current_timestamp(),
            input_count = :input_count,
            accepted_count = :accepted_count,
            rejected_count = :rejected_count,
            duplicate_count = :duplicate_count,
            stale_count = :stale_count,
            duration_seconds = :duration_seconds,
            error_code = :error_code,
            error_message = :error_message

        WHERE run_id = :run_id
          AND stage = :stage
          AND status = 'RUNNING'
        """,
        args={
            "run_id": run_id,
            "stage": stage,
            "status": status,
            "duration_seconds": duration_seconds,
            "error_code": error_code,
            "error_message": error_message,
            **{
                name: metrics.get(name)
                for name in METRIC_COLUMNS
            },
        },
    )

    rows = (
        spark.table(run_table)
        .filter(F.col("run_id") == run_id)
        .select("stage", "status")
        .limit(2)
        .collect()
    )

    if (
        len(rows) != 1
        or rows[0]["stage"] != stage
        or rows[0]["status"] != status
    ):
        raise RuntimeError(
            "Pipeline run audit verification failed."
        )


def execute_cdc_batch(
    spark: SparkSession,
    silver: str,
    audit: str,
    batch_id: str,
    prepare_intent: Callable[
        [datetime], DataFrame
    ] | None = None,
    on_checkpoint: Callable[[str], None] | None = None,
) -> dict:

    intent_table = f"{audit}.cdc_batch_intent"
    target_table = f"{silver}.orders"
    ledger_table = f"{audit}.cdc_event_ledger"
    rejection_table = f"{audit}.rejected_records"
    run_table = f"{audit}.pipeline_runs"

    def checkpoint(name):

        if on_checkpoint is not None:
            on_checkpoint(name)

    # --------------------------------------------------------
    # Protect against overlapping incomplete CDC batches.
    # --------------------------------------------------------

    blocking = (
        spark.table(intent_table)
        .filter(
            (F.col("record_type") == "HEADER")
            & (F.col("batch_id") != batch_id)
            & (
                F.col("status").isNull()
                | (F.col("status") != "COMPLETED")
            )
        )
        .select("batch_id", "status")
        .limit(1)
        .collect()
    )

    if blocking:
        raise RuntimeError(
            f"Recover incomplete CDC batch first: "
            f"{blocking[0]['batch_id']}"
        )

    header = read_batch_header(
        spark,
        intent_table,
        batch_id,
    )

    # --------------------------------------------------------
    # Recover abandoned execution attempts.
    # --------------------------------------------------------

    recover_abandoned_runs(
        spark,
        run_table,
    )

    # --------------------------------------------------------
    # Skip a previously completed and audited batch.
    # --------------------------------------------------------

    if header is not None and header["status"] == "COMPLETED":

        completed_run = spark.table(run_table).filter(
            (F.col("batch_id") == batch_id)
            & (F.col("stage") == STAGE)
            & (F.col("status") == "COMPLETED")
        ).limit(1).count()

        if completed_run:
            return {
                "batch_id": batch_id,
                "status": "SKIPPED",
                "reason": "BATCH_ALREADY_COMPLETED",
            }

    # --------------------------------------------------------
    # Start a distinct execution attempt.
    # --------------------------------------------------------

    run_id = str(uuid4())
    started = monotonic()
    metrics = None

    start_pipeline_run(
        spark,
        run_table,
        batch_id,
        run_id,
    )

    try:

        # Prepare intent only if it does not already exist.

        if header is None:

            if prepare_intent is None:
                raise RuntimeError(
                    "New CDC batch requires an intent preparation function."
                )

            prepare_intent(
                datetime.now(timezone.utc)
            )

            header = read_batch_header(
                spark,
                intent_table,
                batch_id,
            )

            if (
                header is None
                or header["status"] != "PREPARED"
            ):
                raise RuntimeError(
                    "Durable CDC intent preparation failed."
                )

        metrics = header["batch_metrics"].asDict()

        checkpoint("after_intent")

        # A completed header may require only run-audit repair.

        if header["status"] == "COMPLETED":

            finish_pipeline_run(
                spark=spark,
                run_table=run_table,
                run_id=run_id,
                status="COMPLETED",
                metrics=metrics,
                duration_seconds=round(
                    monotonic() - started, 2
                ),
            )

            return {
                "batch_id": batch_id,
                "run_id": run_id,
                "status": "COMPLETED",
                "recovered_run_audit": True,
                **metrics,
            }

        # ----------------------------------------------------
        # Apply or reverify the persisted Silver order state.
        # ----------------------------------------------------

        if header["status"] != "APPLYING":

            transition_batch_status(
                spark,
                intent_table,
                batch_id,
                header["status"],
                "APPLYING",
            )

        merge_result = merge_cdc_orders(
            spark=spark,
            intent_table=intent_table,
            target_table=target_table,
            batch_id=batch_id,
        )

        checkpoint("after_merge")

        transition_batch_status(
            spark,
            intent_table,
            batch_id,
            "APPLYING",
            "APPLIED",
        )

        checkpoint("after_applied")

        # ----------------------------------------------------
        # Persist and reconcile immutable audit outcomes.
        # ----------------------------------------------------

        audit_result = persist_cdc_audit(
            spark=spark,
            intent_table=intent_table,
            ledger_table=ledger_table,
            rejection_table=rejection_table,
            batch_id=batch_id,
        )

        checkpoint("after_audit")

        # ----------------------------------------------------
        # Complete the logical batch before the run audit.
        # ----------------------------------------------------

        transition_batch_status(
            spark,
            intent_table,
            batch_id,
            "APPLIED",
            "COMPLETED",
        )

        checkpoint("after_completed")

        duration = round(
            monotonic() - started, 2
        )

        finish_pipeline_run(
            spark=spark,
            run_table=run_table,
            run_id=run_id,
            status="COMPLETED",
            metrics=metrics,
            duration_seconds=duration,
        )

        return {
            "batch_id": batch_id,
            "run_id": run_id,
            "status": "COMPLETED",
            **metrics,
            "duration_seconds": duration,
            "merge_result": merge_result,
            "audit_result": audit_result,
        }

    except Exception as exc:

        # Preserve durable intent and the original failure.

        try:

            failed_header = read_batch_header(
                spark,
                intent_table,
                batch_id,
            )

            if failed_header is not None:

                metrics = failed_header[
                    "batch_metrics"
                ].asDict()

                failed_status = failed_header["status"]

                if failed_status not in {
                    "FAILED",
                    "COMPLETED",
                }:

                    transition_batch_status(
                        spark,
                        intent_table,
                        batch_id,
                        failed_status,
                        "FAILED",
                    )

        except Exception:

            LOGGER.exception(
                "Unable to update CDC batch failure status."
            )

        try:

            finish_pipeline_run(
                spark=spark,
                run_table=run_table,
                run_id=run_id,
                status="FAILED",
                metrics=metrics,
                duration_seconds=round(
                    monotonic() - started, 2
                ),
                error_code=type(exc).__name__,
                error_message=str(exc)[:2000],
            )

        except Exception:

            LOGGER.exception(
                "Unable to persist CDC run failure audit."
            )

        raise