# ============================================================
# Step 36.6.2 — CDC Batch Input Preparation
#
# Purpose:
# - Identify committed Bronze CDC inputs.
# - Generate deterministic logical batch identities.
# - Reconcile Bronze records against the file manifest.
# - Read consistent Delta table snapshots.
# - Recover incomplete batches before processing new inputs.
# - Connect validated CDC processing modules.
# ============================================================

import hashlib
import json
import re

from datetime import datetime
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.cdc_plan import build_cdc_plan
from src.cdc_intent import persist_cdc_intent
from src.cdc_execution import (
    STAGE,
    execute_cdc_batch,
)


CDC_DATASET = "orders_cdc"

MANIFEST_COLUMNS = [
    "dataset",
    "source_file",
    "content_hash",
    "row_count",
]


def build_batch_id(manifest: list[dict]) -> str:

    identity = sorted(
        [
            {
                "dataset": item["dataset"],
                "source_file": item["source_file"],
                "content_hash": item["content_hash"],
            }
            for item in manifest
        ],
        key=lambda item: (
            item["dataset"],
            item["source_file"],
        ),
    )

    serialized = json.dumps(
        identity,
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()


def get_delta_version(
    spark: SparkSession,
    table: str,
) -> int:

    return int(
        spark.sql(
            f"DESCRIBE HISTORY {table} LIMIT 1"
        ).first()["version"]
    )


def read_delta_snapshot(
    spark: SparkSession,
    table: str,
    version: int,
) -> DataFrame:

    return spark.sql(
        f"SELECT * FROM {table} VERSION AS OF {int(version)}"
    )


def load_cdc_manifest(
    processed_files: DataFrame,
    bronze_success_status: str,
) -> list[dict]:

    records = (
        processed_files.filter(
            F.col("dataset") == CDC_DATASET
        )
        .select(
            *MANIFEST_COLUMNS,
            "status",
        )
        .collect()
    )

    manifest = []
    seen = set()

    for row in records:

        item = row.asDict()

        source_file = item["source_file"]
        content_hash = item["content_hash"]
        row_count = item["row_count"]

        if (
            not source_file
            or not source_file.strip()
            or not content_hash
            or not re.fullmatch(
                r"[0-9a-fA-F]{64}",
                content_hash,
            )
            or row_count is None
            or row_count < 0
        ):
            raise ValueError(
                f"Invalid Bronze CDC manifest: {item}"
            )

        if item["status"] != bronze_success_status:
            raise RuntimeError(
                f"Bronze CDC file is not successfully committed: "
                f"{source_file}"
            )

        if source_file in seen:
            raise ValueError(
                f"Duplicate Bronze file identity: {source_file}"
            )

        seen.add(source_file)

        manifest.append({
            name: item[name]
            for name in MANIFEST_COLUMNS
        })

    return sorted(
        manifest,
        key=lambda item: item["source_file"],
    )


def reconcile_bronze_inputs(
    bronze_events: DataFrame,
    manifest: list[dict],
) -> None:

    expected = {
        item["source_file"]: item["row_count"]
        for item in manifest
    }

    actual = {
        row["_source_file"]: row["count"]

        for row in (
            bronze_events.groupBy("_source_file")
            .count()
            .collect()
        )
    }

    # Empty source files may have no Bronze records.

    for source_file, row_count in expected.items():

        if row_count == 0:
            actual.setdefault(source_file, 0)

    if actual != expected:
        raise RuntimeError(
            "Bronze CDC file reconciliation failed. "
            f"Expected={expected}; Actual={actual}"
        )


def select_pending_manifest(
    manifest: list[dict],
    completed_headers: list,
) -> list[dict]:

    processed = {}

    for header in completed_headers:

        if header["input_manifest"] is None:
            raise RuntimeError(
                "Completed CDC batch has no input manifest."
            )

        for row in header["input_manifest"]:

            item = row.asDict()

            source_file = item["source_file"]

            if item["dataset"] != CDC_DATASET:
                raise RuntimeError(
                    "Unexpected dataset in completed CDC manifest."
                )

            if source_file in processed:
                raise RuntimeError(
                    f"CDC file belongs to multiple completed batches: "
                    f"{source_file}"
                )

            processed[source_file] = item

    current = {
        item["source_file"]: item
        for item in manifest
    }

    # Protect immutable input identities.

    for source_file, previous in processed.items():

        if source_file not in current:
            raise RuntimeError(
                f"Previously processed CDC file is missing: "
                f"{source_file}"
            )

        if current[source_file] != previous:
            raise RuntimeError(
                f"Previously processed CDC file has changed: "
                f"{source_file}"
            )

    return [
        item
        for item in manifest
        if item["source_file"] not in processed
    ]


def run_silver_cdc(
    spark: SparkSession,
    bronze: str,
    silver: str,
    audit: str,
    bronze_success_status: str,
    initial_stage: str,
    on_checkpoint: Callable[[str], None] | None = None,
) -> dict:

    intent_table = f"{audit}.cdc_batch_intent"
    run_table = f"{audit}.pipeline_runs"

    if (
        not bronze_success_status
        or not initial_stage
        or initial_stage == STAGE
    ):
        raise ValueError(
            "Valid Bronze success status and initial Silver "
            "stage are required."
        )

    # --------------------------------------------------------
    # Validate the initial Silver load prerequisite.
    # --------------------------------------------------------

    initial_completed = (
        spark.table(run_table)
        .filter(
            (F.col("stage") == initial_stage)
            & (F.col("status") == "COMPLETED")
        )
        .limit(1)
        .count()
    )

    if not initial_completed:
        raise RuntimeError(
            "Initial Silver processing must complete before CDC."
        )

    # --------------------------------------------------------
    # Inspect durable recovery state.
    # --------------------------------------------------------

    intent = spark.table(intent_table)

    headers = (
        intent.filter(
            F.col("record_type") == "HEADER"
        )
        .select(
            "batch_id",
            "record_key",
            "status",
            "input_manifest",
        )
        .collect()
    )

    header_ids = set()

    for header in headers:

        batch_id = header["batch_id"]

        if (
            not batch_id
            or batch_id in header_ids
            or header["record_key"] != "HEADER"
        ):
            raise RuntimeError(
                "CDC recovery header integrity violation."
            )

        header_ids.add(batch_id)

    orphan_records = (
        intent.select("batch_id").distinct()
        .join(
            intent.filter(
                F.col("record_type") == "HEADER"
            ).select("batch_id").distinct(),
            on="batch_id",
            how="left_anti",
        )
        .limit(1)
        .count()
    )

    if orphan_records:
        raise RuntimeError(
            "CDC intent records exist without a batch header."
        )

    incomplete = [
        header
        for header in headers
        if header["status"] != "COMPLETED"
    ]

    if len(incomplete) > 1:
        raise RuntimeError(
            "Multiple incomplete CDC batches detected. "
            "Manual investigation required."
        )

    # Recover existing intent before reading new inputs.

    if incomplete:

        return execute_cdc_batch(
            spark=spark,
            silver=silver,
            audit=audit,
            batch_id=incomplete[0]["batch_id"],
            on_checkpoint=on_checkpoint,
        )

    completed_headers = [
        header
        for header in headers
        if header["status"] == "COMPLETED"
    ]

    # --------------------------------------------------------
    # Repair completed batches with missing run completion.
    # --------------------------------------------------------

    completed_run_ids = {
        row["batch_id"]

        for row in (
            spark.table(run_table)
            .filter(
                (F.col("stage") == STAGE)
                & (F.col("status") == "COMPLETED")
            )
            .select("batch_id")
            .distinct()
            .collect()
        )
    }

    for header in completed_headers:

        if header["batch_id"] not in completed_run_ids:

            return execute_cdc_batch(
                spark=spark,
                silver=silver,
                audit=audit,
                batch_id=header["batch_id"],
                on_checkpoint=on_checkpoint,
            )

    # --------------------------------------------------------
    # Capture consistent input table versions.
    # --------------------------------------------------------

    tables = {
        "bronze_events": f"{bronze}.orders_cdc_raw",
        "processed_files": f"{audit}.processed_files",
        "current_orders": f"{silver}.orders",
        "customers": f"{silver}.customers",
        "products": f"{silver}.products",
        "ledger": f"{audit}.cdc_event_ledger",
        "rejections": f"{audit}.rejected_records",
    }

    starting_versions = {
        table: get_delta_version(spark, table)
        for table in tables.values()
    }

    snapshots = {
        name: read_delta_snapshot(
            spark,
            table,
            starting_versions[table],
        )

        for name, table in tables.items()
    }

    # --------------------------------------------------------
    # Validate Bronze CDC inputs and select new files.
    # --------------------------------------------------------

    manifest = load_cdc_manifest(
        snapshots["processed_files"],
        bronze_success_status,
    )

    reconcile_bronze_inputs(
        snapshots["bronze_events"],
        manifest,
    )

    pending_manifest = select_pending_manifest(
        manifest,
        completed_headers,
    )

    if not pending_manifest:

        return {
            "status": "SKIPPED",
            "reason": "NO_NEW_CDC_FILES",
            "input_count": 0,
        }

    batch_id = build_batch_id(pending_manifest)

    pending_files = [
        item["source_file"]
        for item in pending_manifest
    ]

    events = snapshots["bronze_events"].filter(
        F.col("_source_file").isin(pending_files)
    )

    # --------------------------------------------------------
    # Prepare durable intent only for a new logical batch.
    # --------------------------------------------------------

    def prepare_intent(
        prepared_at: datetime,
    ) -> DataFrame:

        outcomes, final_states = build_cdc_plan(
            events=events,
            current_orders=snapshots["current_orders"],
            customers=snapshots["customers"],
            products=snapshots["products"],
            ledger=snapshots["ledger"],
            rejected_records=snapshots["rejections"],
        )

        return persist_cdc_intent(
            spark=spark,
            intent_table=intent_table,
            batch_id=batch_id,
            input_manifest=pending_manifest,
            starting_versions=starting_versions,
            outcomes=outcomes,
            final_states=final_states,
            current_orders=snapshots["current_orders"],
            prepared_at=prepared_at,
        )

    return execute_cdc_batch(
        spark=spark,
        silver=silver,
        audit=audit,
        batch_id=batch_id,
        prepare_intent=prepare_intent,
        on_checkpoint=on_checkpoint,
    )