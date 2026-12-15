# Step 48.1 — Integrated Gold State Construction
# Purpose: Reconstruct deterministic Gold states from pinned snapshots.

from src.cdc_batch import read_delta_snapshot

from src.gold_schemas import GOLD_TABLE_SCHEMAS

from src.gold_dimensions import (
    build_dim_customer,
    build_dim_product,
    build_dim_date,
)

from src.gold_facts import build_fact_orders

from src.gold_aggregations import build_revenue_aggregations

from src.gold_persistence import prepare_gold_state

from src.gold_quality import validate_gold_references

from src.gold_publication import build_gold_batch_id

from src.cdc_batch import get_delta_version

from src.gold_schemas import GOLD_TABLE_KEYS

from src.gold_persistence import merge_gold_table

from src.gold_quality import (
    assert_records_match,
    validate_gold_reconciliation,
)

from src.gold_publication import (
    read_gold_publication,
    transition_gold_publication,
)


import logging

from time import monotonic
from uuid import uuid4

from pyspark.sql import functions as F

from src.cdc_execution import (
    start_pipeline_run,
    finish_pipeline_run,
    recover_abandoned_runs,
)

from src.gold_publication import (
    prepare_gold_publication,
    find_incomplete_gold_publication,
    read_latest_gold_publication,
)



def prepare_gold_targets(
    spark,
    publication,
    model_version: str,
    source_tables: dict[str, str],
    gold_tables: dict[str, str],
) -> dict:
    """Reconstruct the intended Gold state from persistent publication metadata."""

    # Protect recovery from incompatible transformation code.

    if publication.model_version != model_version:
        raise ValueError(
            "Gold recovery model version mismatch"
        )

    expected_batch_id = build_gold_batch_id(
        publication.model_version,
        publication.source_versions,
    )

    if publication.batch_id != expected_batch_id:
        raise ValueError(
            "Gold publication batch identity mismatch"
        )

    # Validate configured source and target identities.

    if (
        set(source_tables) != {
            "customers", "products", "orders"
        }
        or set(source_tables.values())
            != set(publication.source_versions)
        or any(
            table.split(".")[-1] != name
            for name, table in source_tables.items()
        )
    ):
        raise ValueError(
            "Gold source snapshot identity mismatch"
        )

    if (
        set(gold_tables) != set(GOLD_TABLE_SCHEMAS)
        or set(gold_tables.values())
            != set(publication.starting_gold_versions)
        or any(
            table.split(".")[-1] != name
            for name, table in gold_tables.items()
        )
    ):
        raise ValueError(
            "Gold starting snapshot identity mismatch"
        )

    # Read immutable Silver source snapshots.

    sources = {
        name: read_delta_snapshot(
            spark,
            table,
            publication.source_versions[table],
        )
        for name, table in source_tables.items()
    }

    # Read original Gold target snapshots.

    starting = {
        name: read_delta_snapshot(
            spark,
            table,
            publication.starting_gold_versions[table],
        )
        for name, table in gold_tables.items()
    }

    # Reuse existing validated business transformations.

    facts = build_fact_orders(
        sources["orders"]
    )

    business = {
        "dim_customer": build_dim_customer(
            sources["customers"]
        ),
        "dim_product": build_dim_product(
            sources["products"]
        ),
        "dim_date": build_dim_date(
            sources["orders"]
        ),
        "fact_orders": facts,
        **build_revenue_aggregations(facts),
    }

    # Reconstruct deterministic intended target states.

    intended = {
        name: prepare_gold_state(
            business=business[name],
            starting=starting[name],
            table_name=name,
            prepared_at=publication.prepared_at,
        )
        for name in GOLD_TABLE_SCHEMAS
    }

    # Protect the pipeline before any Gold persistence.

    validate_gold_references(
        facts=intended["fact_orders"],
        customers=intended["dim_customer"],
        products=intended["dim_product"],
        dates=intended["dim_date"],
    )

    return {
        "sources": sources,
        "starting": starting,
        "intended": intended,
    }

# Step 48.2 — Integrated Gold Persistence and Publication
# Purpose: Persist, reconcile and publish a consistent Gold release.


def execute_gold_publication(
    spark,
    publication_table: str,
    batch_id: str,
    model_version: str,
    source_tables: dict[str, str],
    gold_tables: dict[str, str],
    on_checkpoint=None,
) -> dict:
    """Execute or recover a prepared Gold publication."""

    def checkpoint(name):

        if on_checkpoint is not None:
            on_checkpoint(name)

    publication = read_gold_publication(
        spark,
        publication_table,
        batch_id,
    )

    if publication is None:
        raise ValueError(
            f"Gold publication not found: {batch_id}"
        )

    if publication.status not in {
        "PREPARED",
        "BUILDING",
        "VALIDATED",
        "FAILED",
    }:
        raise ValueError(
            f"Gold publication is not executable: "
            f"{publication.status}"
        )

    # Reconstruct the original intended state.

    prepared = prepare_gold_targets(
        spark=spark,
        publication=publication,
        model_version=model_version,
        source_tables=source_tables,
        gold_tables=gold_tables,
    )

    sources = prepared["sources"]
    starting = prepared["starting"]
    intended = prepared["intended"]

    # Begin or resume persistence.

    if publication.status in {"PREPARED", "FAILED"}:

        publication = transition_gold_publication(
            spark,
            publication_table,
            batch_id,
            "BUILDING",
        )

    table_results = {}

    # Previously validated publications must not
    # perform additional business writes.

    if publication.status == "BUILDING":

        for table_name in GOLD_TABLE_SCHEMAS:

            table_results[table_name] = merge_gold_table(
                spark=spark,
                target_table=gold_tables[table_name],
                table_name=table_name,
                starting=starting[table_name],
                intended=intended[table_name],
            )

            checkpoint(f"after_merge_{table_name}")


    # Capture exact versions for the candidate release.

    published_versions = {
        table: get_delta_version(
            spark,
            table,
        )
        for table in gold_tables.values()
    }

    # Validate the same snapshots that consumers will read.
    # Never reconcile unpinned latest-table DataFrames.

    persisted = {
        name: read_delta_snapshot(
            spark,
            table,
            published_versions[table],
        )
        for name, table in gold_tables.items()
    }

    # Validate structural, referential and financial correctness.

    validate_gold_reconciliation(
        silver_customers=sources["customers"],
        silver_products=sources["products"],
        silver_orders=sources["orders"],
        starting_dates=starting["dim_date"],
        gold_tables=persisted,
    )

    # Business attributes are already reconciled above.
    # Independently protect deterministic audit timestamps.

    for table_name in (
        "dim_customer",
        "dim_product",
        "fact_orders",
    ):

        audit_columns = [
            GOLD_TABLE_KEYS[table_name],
            "_created_at",
            "_updated_at",
        ]

        assert_records_match(
            expected=intended[table_name].select(
                *audit_columns
            ),
            actual=persisted[table_name].select(
                *audit_columns
            ),
            table_name=f"{table_name}.audit_timestamps",
        )

    # Mark the candidate release as validated.

    publication = transition_gold_publication(
        spark,
        publication_table,
        batch_id,
        "VALIDATED",
    )
    checkpoint("after_validation")

    # Atomically publish the validated snapshot inventory.

    publication = transition_gold_publication(
        spark,
        publication_table,
        batch_id,
        "PUBLISHED",
        published_versions,
    )

    return {
        "batch_id": batch_id,
        "status": publication.status,
        "published_at": publication.published_at,
        "published_versions": publication.published_versions,
        "table_results": table_results,
    }

# Step 48.3.3 — Gold Execution and Audit Recovery
# Purpose: Coordinate publication, execution auditing and safe recovery.


LOGGER = logging.getLogger(__name__)

GOLD_STAGE = "GOLD"


def repair_published_gold_audit(
    spark,
    publication_table: str,
    run_table: str,
):
    """Repair missing completion audit for a published Gold release."""

    completed_batches = (
        spark.table(run_table)
        .filter(
            (F.col("stage") == GOLD_STAGE)
            & (F.col("status") == "COMPLETED")
        )
        .select("batch_id")
    )

    missing_audit = (
        spark.table(publication_table)
        .filter(F.col("status") == "PUBLISHED")
        .join(
            completed_batches,
            on="batch_id",
            how="left_anti",
        )
        .limit(2)
        .collect()
    )

    if not missing_audit:
        return None

    if len(missing_audit) > 1:
        raise RuntimeError(
            "Multiple published Gold batches require audit repair"
        )

    publication = read_latest_gold_publication(
        spark,
        publication_table,
    )

    if publication.batch_id != missing_audit[0].batch_id:
        raise RuntimeError(
            "Unexpected historical Gold audit inconsistency"
        )

    batch_id = publication.batch_id

    running = (
        spark.table(run_table)
        .filter(
            (F.col("batch_id") == batch_id)
            & (F.col("stage") == GOLD_STAGE)
            & (F.col("status") == "RUNNING")
        )
        .select("run_id", "started_at")
        .limit(2)
        .collect()
    )

    if len(running) > 1:
        raise RuntimeError(
            "Multiple running Gold execution attempts detected"
        )

    if running:

        run_id = running[0].run_id

        # Measure elapsed time through the successful publication,
        # excluding downtime before audit recovery.

        duration = round(
            (
                publication.published_at
                - running[0].started_at
            ).total_seconds(),
            2,
        )

        if duration < 0:
            raise RuntimeError(
                "Invalid Gold execution timestamps"
            )

    else:

        # Create a separate audit-only recovery attempt.

        run_id = str(uuid4())
        started = monotonic()

        start_pipeline_run(
            spark,
            run_table,
            batch_id,
            run_id,
            stage=GOLD_STAGE,
        )

        duration = round(monotonic() - started, 2)

    finish_pipeline_run(
        spark=spark,
        run_table=run_table,
        run_id=run_id,
        status="COMPLETED",
        metrics=None,
        duration_seconds=duration,
        stage=GOLD_STAGE,
    )

    return {
        "batch_id": batch_id,
        "run_id": run_id,
        "status": "COMPLETED",
        "recovered_run_audit": True,
    }


def run_gold_pipeline(
    spark,
    silver: str,
    gold: str,
    audit: str,
    model_version: str,
    on_checkpoint=None,
) -> dict:
    """Execute or recover Gold under the controlled single-writer model."""

    publication_table = f"{audit}.gold_publications"
    run_table = f"{audit}.pipeline_runs"

    source_tables = {
        name: f"{silver}.{name}"
        for name in ("customers", "products", "orders")
    }

    gold_tables = {
        name: f"{gold}.{name}"
        for name in GOLD_TABLE_SCHEMAS
    }

    def checkpoint(name):

        if on_checkpoint is not None:
            on_checkpoint(name)

    # Repair successful publications before marking
    # abandoned execution attempts as failed.

    repaired_audit = repair_published_gold_audit(
        spark,
        publication_table,
        run_table,
    )

    recover_abandoned_runs(
        spark,
        run_table,
        stage=GOLD_STAGE,
    )

    # Recover incomplete publication before accepting new input.

    publication = find_incomplete_gold_publication(
        spark,
        publication_table,
    )

    if publication is None:

        source_versions = {
            table: get_delta_version(spark, table)
            for table in source_tables.values()
        }

        batch_id = build_gold_batch_id(
            model_version,
            source_versions,
        )

        publication = read_gold_publication(
            spark,
            publication_table,
            batch_id,
        )

        # Completed batch replay requires no business writes.

        if publication is not None:

            latest = read_latest_gold_publication(
                spark,
                publication_table,
            )

            if (
                publication.status != "PUBLISHED"
                or latest.batch_id != batch_id
            ):
                raise RuntimeError(
                    "Unexpected Gold publication replay state"
                )

            return {
                "batch_id": batch_id,
                "status": "SKIPPED",
                "reason": "BATCH_ALREADY_PUBLISHED",
                "published_versions": publication.published_versions,
                "audit_repair": repaired_audit,
            }

        starting_gold_versions = {
            table: get_delta_version(spark, table)
            for table in gold_tables.values()
        }

        publication = prepare_gold_publication(
            spark=spark,
            publication_table=publication_table,
            model_version=model_version,
            source_versions=source_versions,
            starting_gold_versions=starting_gold_versions,
        )

    batch_id = publication.batch_id

    # Do not recover a batch using incompatible model code.

    if publication.model_version != model_version:
        raise RuntimeError(
            "Gold recovery model version mismatch"
        )

    run_id = str(uuid4())
    started = monotonic()

    start_pipeline_run(
        spark,
        run_table,
        batch_id,
        run_id,
        stage=GOLD_STAGE,
    )

    try:

        checkpoint("after_intent")

        result = execute_gold_publication(
            spark=spark,
            publication_table=publication_table,
            batch_id=batch_id,
            model_version=model_version,
            source_tables=source_tables,
            gold_tables=gold_tables,
            on_checkpoint=on_checkpoint,
        )

        checkpoint("after_publication")

        # One verified fact record represents one Silver order.
        # Count the published snapshot, not the latest table state.

        fact_table = gold_tables["fact_orders"]

        order_count = read_delta_snapshot(
            spark,
            fact_table,
            result["published_versions"][fact_table],
        ).count()

        metrics = {
            "input_count": order_count,
            "accepted_count": order_count,
            "rejected_count": 0,
        }

        duration = round(monotonic() - started, 2)

        finish_pipeline_run(
            spark=spark,
            run_table=run_table,
            run_id=run_id,
            status="COMPLETED",
            metrics=metrics,
            duration_seconds=duration,
            stage=GOLD_STAGE,
        )

        return {
            **result,
            "run_id": run_id,
            **metrics,
            "duration_seconds": duration,
            "audit_repair": repaired_audit,
        }

    except Exception as exc:

        try:

            current = read_gold_publication(
                spark,
                publication_table,
                batch_id,
            )

            if current is None:
                raise RuntimeError(
                    "Gold publication metadata unavailable"
                )

            # A published release is already successful.
            # Leave unfinished auditing for the recovery routine.

            if current.status == "PUBLISHED":

                LOGGER.warning(
                    "Gold batch published; run audit requires verification: %s",
                    batch_id,
                )

            else:

                if current.status != "FAILED":

                    transition_gold_publication(
                        spark,
                        publication_table,
                        batch_id,
                        "FAILED",
                    )

                finish_pipeline_run(
                    spark=spark,
                    run_table=run_table,
                    run_id=run_id,
                    status="FAILED",
                    metrics=None,
                    duration_seconds=round(
                        monotonic() - started,
                        2,
                    ),
                    error_code=type(exc).__name__,
                    error_message=str(exc)[:2000],
                    stage=GOLD_STAGE,
                )

        except Exception:

            LOGGER.exception(
                "Unable to persist Gold failure audit"
            )

        # Preserve the original execution exception.

        raise