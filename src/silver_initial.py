# Step 33.5 — Reusable initial Silver execution
# Purpose: Execute and recover initial loads using explicit namespaces.
# Requires exclusive execution; checkpoint callback is optional for tests.
from datetime import datetime, timezone
import logging
from uuid import uuid4
from pyspark.sql import functions as F
from src.silver_transformations import transform_customers, transform_products, transform_initial_orders
from src.silver_merge import merge_dimension, merge_initial_orders
from src.silver_rejections import build_rejections, persist_rejections
from src.bronze_schemas import CUSTOMER_SCHEMA, PRODUCT_SCHEMA, ORDER_SCHEMA

logger = logging.getLogger(__name__)


def execute_silver_initial(
    spark, silver, audit, batch_id, manifest_rows, bronze_sources,
    total_input_count, *, on_checkpoint=None,
):
    """Execute one initial batch under the single-writer contract."""
    stage = "SILVER_INITIAL"
    pipeline_runs_table = f"{audit}.pipeline_runs"
    prior = spark.table(pipeline_runs_table).filter(F.col("stage") == stage)
    if prior.filter(F.col("batch_id") != batch_id).limit(1).count():
        raise RuntimeError("Different initial batch already registered; manual review required.")
    if prior.filter(F.col("status") == "COMPLETED").limit(1).count():
        return f"SKIPPED: Initial Silver batch already completed: {batch_id}"

    # ------------------------------------------------------------
    # Prevent initial processing after CDC has started
    # ------------------------------------------------------------

    cdc_exists = (
        spark.table(f"{audit}.cdc_event_ledger")
        .limit(1)
        .count()
    )

    cdc_order_state_exists = (
        spark.table(f"{silver}.orders")
        .filter(F.col("last_event_id").isNotNull())
        .limit(1)
        .count()
    )

    if cdc_exists or cdc_order_state_exists:
        raise RuntimeError(
            "Initial ingestion blocked: CDC processing has started."
        )

    print("CDC-state protection check: PASS")


    # Recover abandoned attempts only under the exclusive-writer contract.
    spark.sql(f"""
        UPDATE {pipeline_runs_table}
        SET status = 'FAILED', completed_at = current_timestamp(),
            duration_seconds = (unix_micros(current_timestamp()) - unix_micros(started_at)) / 1000000.0,
            error_code = 'INTERRUPTED_RUN', error_message = 'Recovered abandoned execution'
        WHERE stage = :stage AND batch_id = :batch_id AND status = 'RUNNING'
    """, args={"stage": stage, "batch_id": batch_id})

    started_at = datetime.now(timezone.utc)
    run_id = str(uuid4())
    identity = {"run_id": run_id, "batch_id": batch_id, "stage": stage}
    expected_counts = {row["dataset"]: row["row_count"] for row in manifest_rows}
    processing_metrics = {}


    def process_dataset(dataset, key, accepted, rejected, schema):
        accepted_count = accepted.count()
        rejected_count = rejected.count()
        if expected_counts[dataset] != accepted_count + rejected_count:
            raise RuntimeError(f"Record reconciliation failed: {dataset}")
        if rejected_count:
            persist_rejections(spark, build_rejections(
                df=rejected, dataset=dataset, key_column=key,
                batch_id=batch_id, payload_columns=schema.fieldNames(),
            ), f"{audit}.rejected_records")
        target = f"{silver}.{dataset}"
        if dataset == "orders":
            merge_initial_orders(spark, accepted, target)
        else:
            merge_dimension(spark, accepted, target, key)
        # Compare all deterministic fields, excluding generated timestamps.
        columns = [name for name in accepted.columns if name not in {"_created_at", "_updated_at"}]
        expected = accepted.select(*columns)
        actual = spark.table(target).select(*columns)
        if expected.exceptAll(actual).unionByName(actual.exceptAll(expected)).limit(1).count():
            raise RuntimeError(f"Persisted content reconciliation failed: {dataset}")
        processing_metrics[dataset] = (accepted_count, rejected_count)
        print(f"{dataset}: Accepted={accepted_count}, Rejected={rejected_count} | PASS")


    try:
        spark.sql(f"""
            INSERT INTO {pipeline_runs_table}
            (run_id, batch_id, stage, status, started_at, input_count)
            VALUES (:run_id, :batch_id, :stage, 'RUNNING', :started_at, :input_count)
        """, args={**identity, "started_at": started_at, "input_count": total_input_count})

        if on_checkpoint:
            on_checkpoint("before_write")

        for dataset, key, transform, schema in [
            ("customers", "customer_id", transform_customers, CUSTOMER_SCHEMA),
            ("products", "product_id", transform_products, PRODUCT_SCHEMA),
        ]:
            accepted, rejected = transform(bronze_sources[dataset])
            process_dataset(dataset, key, accepted, rejected, schema)
            if on_checkpoint:
                on_checkpoint(f"after_{dataset}")

        accepted, rejected = transform_initial_orders(
            orders=bronze_sources["orders"], customers=spark.table(f"{silver}.customers"),
            products=spark.table(f"{silver}.products"),
        )
        process_dataset("orders", "order_id", accepted, rejected, ORDER_SCHEMA)
        total_accepted_count = sum(m[0] for m in processing_metrics.values())
        total_rejected_count = sum(m[1] for m in processing_metrics.values())
        if total_input_count != total_accepted_count + total_rejected_count:
            raise RuntimeError("Overall Silver reconciliation failed.")

        completed_at = datetime.now(timezone.utc)

        duration_seconds = (
            completed_at - started_at
        ).total_seconds()

        spark.sql(
            f"""
            UPDATE {pipeline_runs_table}
            SET
                status = 'COMPLETED',
                completed_at = :completed_at,
                accepted_count = :accepted_count,
                rejected_count = :rejected_count,
                duration_seconds = :duration_seconds
            WHERE run_id = :run_id
              AND batch_id = :batch_id
              AND stage = :stage
              AND status = 'RUNNING'
            """,
            args={
                "completed_at": completed_at,
                "accepted_count": total_accepted_count,
                "rejected_count": total_rejected_count,
                "duration_seconds": duration_seconds,
                "run_id": run_id,
                "batch_id": batch_id,
                "stage": stage,
            },
        )

        # Verify persisted execution status

        run_records = (
            spark.table(pipeline_runs_table)
            .filter(
                (F.col("run_id") == run_id)
                & (F.col("batch_id") == batch_id)
                & (F.col("stage") == stage)
            )
            .select(
                "status",
                "input_count",
                "accepted_count",
                "rejected_count",
                "completed_at",
                "duration_seconds",
            )
            .limit(2)
            .collect()
        )

        if len(run_records) != 1:
            raise RuntimeError(
                "Pipeline execution audit integrity violation."
            )

        result = run_records[0]

        if (
            result["status"] != "COMPLETED"
            or result["input_count"] != total_input_count
            or result["accepted_count"] != total_accepted_count
            or result["rejected_count"] != total_rejected_count
            or result["completed_at"] is None
            or result["duration_seconds"] is None
            or result["duration_seconds"] < 0
        ):
            raise RuntimeError(
                "Pipeline execution finalization validation failed."
            )

        print(f"Stage: {stage}")
        print(f"Run ID: {run_id}")
        print(f"Input records: {result['input_count']}")
        print(f"Accepted records: {result['accepted_count']}")
        print(f"Rejected records: {result['rejected_count']}")
        print(f"Duration: {result['duration_seconds']:.2f} seconds")
        print(f"Execution status: {result['status']}")
        print("Persistent execution finalization: PASS")
        return "COMPLETED"
    except Exception:
        try:
            spark.sql(f"""
                UPDATE {pipeline_runs_table}
                SET status = 'FAILED', completed_at = current_timestamp(),
                    duration_seconds = (unix_micros(current_timestamp()) - unix_micros(started_at)) / 1000000.0,
                    error_code = 'SILVER_INITIAL_FAILED', error_message = 'Execution failed; inspect job logs'
                WHERE run_id = :run_id AND batch_id = :batch_id
                  AND stage = :stage AND status = 'RUNNING'
            """, args=identity)
        except Exception:
            logger.exception("Unable to persist failure status; recovery required")
        raise
