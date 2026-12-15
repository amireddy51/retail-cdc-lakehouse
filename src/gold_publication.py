# Step 47.5.1 — Gold Publication Preparation
# Purpose: Persist deterministic batch identity and recovery snapshots.

import hashlib
import json

from uuid import uuid4
from pyspark.sql.types import StructType

from src.cdc_batch import read_delta_snapshot

from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.gold_schemas import (
    GOLD_PUBLICATION_SCHEMA,
    GOLD_TABLE_SCHEMAS,
)


def validate_version_map(
    versions: dict[str, int],
    expected_tables: set[str],
) -> None:
    """Validate required snapshot identifiers and versions."""

    if not isinstance(versions, dict):
        raise ValueError("Invalid Gold publication version map")

    for table_name, version in versions.items():

        if (
            not isinstance(table_name, str)
            or len(table_name.split(".")) != 3
            or not all(table_name.split("."))
            or type(version) is not int
            or version < 0
        ):
            raise ValueError(
                f"Invalid publication snapshot: {table_name}"
            )

    actual_tables = {
        table_name.split(".")[-1]
        for table_name in versions
    }

    if (
        actual_tables != expected_tables
        or len(versions) != len(expected_tables)
    ):
        raise ValueError(
            "Gold publication snapshot inventory mismatch"
        )


def build_gold_batch_id(
    model_version: str,
    source_versions: dict[str, int],
) -> str:
    """Generate a deterministic logical publication identifier."""

    if (
        not isinstance(model_version, str)
        or not model_version.strip()
    ):
        raise ValueError("Invalid Gold model version")

    validate_version_map(
        source_versions,
        {"customers", "products", "orders"},
    )

    payload = {
        "model_version": model_version,
        "source_versions": source_versions,
    }

    canonical_payload = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        canonical_payload.encode("utf-8")
    ).hexdigest()


def read_gold_publication(
    spark,
    publication_table: str,
    batch_id: str,
):
    """Read a single persistent publication manifest."""

    records = (
        spark.table(publication_table)
        .filter(F.col("batch_id") == batch_id)
        .limit(2)
        .collect()
    )

    if len(records) > 1:
        raise ValueError(
            f"Duplicate Gold publication batch: {batch_id}"
        )

    return records[0] if records else None


def prepare_gold_publication(
    spark,
    publication_table: str,
    model_version: str,
    source_versions: dict[str, int],
    starting_gold_versions: dict[str, int],
):
    """Create publication intent or reuse existing recovery metadata."""

    batch_id = build_gold_batch_id(
        model_version,
        source_versions,
    )

    existing = read_gold_publication(
        spark,
        publication_table,
        batch_id,
    )

    # Preserve original recovery metadata on replay.

    if existing is not None:

        if (
            existing.model_version != model_version
            or existing.source_versions != source_versions
        ):
            raise ValueError(
                f"Gold publication identity conflict: {batch_id}"
            )

        validate_version_map(
            existing.starting_gold_versions,
            set(GOLD_TABLE_SCHEMAS),
        )

        return existing

    # An unfinished publication must be recovered
    # before preparing a different logical batch.

    incomplete_exists = (
        spark.table(publication_table)
        .filter(F.col("status") != "PUBLISHED")
        .limit(1)
        .count()
        > 0
    )

    if incomplete_exists:
        raise ValueError(
            "An incomplete Gold publication requires recovery"
        )

    validate_version_map(
        starting_gold_versions,
        set(GOLD_TABLE_SCHEMAS),
    )

    prepared_at = datetime.now(timezone.utc)

    manifest = {
        "batch_id": batch_id,
        "model_version": model_version,
        "source_versions": source_versions,
        "starting_gold_versions": starting_gold_versions,
        "published_versions": None,
        "status": "PREPARED",
        "prepared_at": prepared_at,
        "published_at": None,
        "updated_at": prepared_at,
    }

    (
        spark.createDataFrame(
            [
                tuple(
                    manifest[column]
                    for column in GOLD_PUBLICATION_SCHEMA.names
                )
            ],
            schema=GOLD_PUBLICATION_SCHEMA,
        )
        .write
        .mode("append")
        .saveAsTable(publication_table)
    )

    return read_gold_publication(
        spark,
        publication_table,
        batch_id,
    )

# Step 47.5.2 — Gold Publication Lifecycle
# Purpose: Enforce controlled publication transitions and immutable releases.


GOLD_PUBLICATION_TRANSITIONS = {
    "PREPARED": {"BUILDING", "FAILED"},
    "BUILDING": {"VALIDATED", "FAILED"},
    "VALIDATED": {"PUBLISHED", "FAILED"},
    "FAILED": {"BUILDING"},
    "PUBLISHED": set(),
}


def transition_gold_publication(
    spark,
    publication_table: str,
    batch_id: str,
    target_status: str,
    published_versions: dict[str, int] | None = None,
):
    """Apply a controlled and replay-safe publication transition."""

    if target_status not in GOLD_PUBLICATION_TRANSITIONS:
        raise ValueError(
            f"Unsupported Gold publication status: {target_status}"
        )

    current = read_gold_publication(
        spark,
        publication_table,
        batch_id,
    )

    if current is None:
        raise ValueError(
            f"Gold publication not found: {batch_id}"
        )

    current_status = current.status

    if current_status not in GOLD_PUBLICATION_TRANSITIONS:
        raise ValueError(
            f"Invalid persisted publication status: {current_status}"
        )

    # Validate the release snapshot inventory.

    if target_status == "PUBLISHED":

        validate_version_map(
            published_versions,
            set(GOLD_TABLE_SCHEMAS),
        )

        validate_version_map(
            current.starting_gold_versions,
            set(GOLD_TABLE_SCHEMAS),
        )

        if (
            set(published_versions)
            != set(current.starting_gold_versions)
        ):
            raise ValueError(
                "Gold published snapshot identity mismatch"
            )

        if any(
            version < current.starting_gold_versions[table]
            for table, version in published_versions.items()
        ):
            raise ValueError(
                "Gold published snapshot precedes starting version"
            )

    elif published_versions is not None:

        raise ValueError(
            "Published versions require PUBLISHED status"
        )

    # Protect persisted publication metadata.

    if current_status == "PUBLISHED":

        if (
            current.published_versions is None
            or current.published_at is None
        ):
            raise ValueError(
                "Incomplete published Gold metadata"
            )

    elif (
        current.published_versions is not None
        or current.published_at is not None
    ):
        raise ValueError(
            "Unexpected publication release metadata"
        )

    # An exact transition replay must not change timestamps
    # or generate another business transaction.

    if current_status == target_status:

        if (
            target_status == "PUBLISHED"
            and current.published_versions != published_versions
        ):
            raise ValueError(
                "Published Gold snapshot is immutable"
            )

        return current

    # Reject invalid lifecycle transitions.

    if target_status not in GOLD_PUBLICATION_TRANSITIONS[
        current_status
    ]:
        raise ValueError(
            f"Invalid Gold publication transition: "
            f"{current_status} -> {target_status}"
        )

    # Safely identify the manifest table.

    identifiers = publication_table.split(".")

    if (
        len(identifiers) != 3
        or identifiers[-1] != "gold_publications"
        or any(
            not part
            or not part.replace("_", "").isalnum()
            for part in identifiers
        )
    ):
        raise ValueError(
            f"Invalid Gold publication table: {publication_table}"
        )

    quoted_table = ".".join(
        f"`{part}`" for part in identifiers
    )

    transition_time = datetime.now(timezone.utc)

    published_at = (
        transition_time
        if target_status == "PUBLISHED"
        else None
    )

    update_columns = [
        "batch_id",
        "status",
        "published_versions",
        "published_at",
        "updated_at",
    ]

    update_schema = StructType([
        GOLD_PUBLICATION_SCHEMA[column]
        for column in update_columns
    ])

    update_source = spark.createDataFrame(
        [
            (
                batch_id,
                target_status,
                published_versions,
                published_at,
                transition_time,
            )
        ],
        schema=update_schema,
    )

    view_name = f"_gold_publication_{uuid4().hex}"

    update_source.createOrReplaceTempView(view_name)

    try:

        spark.sql(
            f"""
            MERGE INTO {quoted_table} AS t
            USING {view_name} AS s
            ON t.batch_id = s.batch_id

            WHEN MATCHED
                AND t.status = '{current_status}'
            THEN UPDATE SET
                t.status = s.status,
                t.published_versions = s.published_versions,
                t.published_at = s.published_at,
                t.updated_at = s.updated_at
            """
        ).collect()

    finally:

        spark.catalog.dropTempView(view_name)

    # Confirm the committed publication state.

    committed = read_gold_publication(
        spark,
        publication_table,
        batch_id,
    )

    if (
        committed is None
        or committed.status != target_status
        or committed.published_versions != published_versions
        or (
            target_status == "PUBLISHED"
            and committed.published_at is None
        )
    ):
        raise ValueError(
            f"Gold publication transition verification failed: "
            f"{batch_id}"
        )

    return committed

# Step 47.5.3 — Publication Recovery and Snapshot Reader
# Purpose: Discover unfinished releases and provide consistent Gold reads.


def find_incomplete_gold_publication(
    spark,
    publication_table: str,
):
    """Discover the unfinished publication requiring recovery."""

    records = (
        spark.table(publication_table)
        .filter(
            ~F.col("status").eqNullSafe(
                F.lit("PUBLISHED")
            )
        )
        .limit(2)
        .collect()
    )

    if not records:
        return None

    if len(records) > 1:
        raise ValueError(
            "Multiple incomplete Gold publications detected"
        )

    publication = records[0]

    if publication.status not in {
        "PREPARED",
        "BUILDING",
        "VALIDATED",
        "FAILED",
    }:
        raise ValueError(
            "Invalid incomplete Gold publication status"
        )

    expected_batch_id = build_gold_batch_id(
        publication.model_version,
        publication.source_versions,
    )

    if publication.batch_id != expected_batch_id:
        raise ValueError(
            "Gold publication batch identity mismatch"
        )

    validate_version_map(
        publication.starting_gold_versions,
        set(GOLD_TABLE_SCHEMAS),
    )

    if (
        publication.prepared_at is None
        or publication.published_versions is not None
        or publication.published_at is not None
    ):
        raise ValueError(
            "Invalid incomplete Gold publication metadata"
        )

    return publication


def read_latest_gold_publication(
    spark,
    publication_table: str,
):
    """Retrieve the latest successfully published release."""

    records = (
        spark.table(publication_table)
        .filter(F.col("status") == "PUBLISHED")
        .orderBy(
            F.col("published_at").desc_nulls_first()
        )
        .limit(2)
        .collect()
    )

    if not records:
        raise ValueError(
            "No published Gold release is available"
        )

    publication = records[0]

    if publication.published_at is None:
        raise ValueError(
            "Invalid published Gold timestamp"
        )

    if (
        len(records) > 1
        and records[1].published_at
        == publication.published_at
    ):
        raise ValueError(
            "Ambiguous latest Gold publication"
        )

    validate_version_map(
        publication.published_versions,
        set(GOLD_TABLE_SCHEMAS),
    )

    validate_version_map(
        publication.starting_gold_versions,
        set(GOLD_TABLE_SCHEMAS),
    )

    if (
        set(publication.published_versions)
        != set(publication.starting_gold_versions)
    ):
        raise ValueError(
            "Gold published snapshot identity mismatch"
        )

    if any(
        version < publication.starting_gold_versions[table]
        for table, version
        in publication.published_versions.items()
    ):
        raise ValueError(
            "Invalid published Gold snapshot version"
        )

    return publication


def read_published_gold(
    spark,
    publication_table: str,
    expected_gold_tables: set[str],
) -> dict:
    """Read all Gold tables from one immutable publication."""

    publication = read_latest_gold_publication(
        spark,
        publication_table,
    )

    published_versions = publication.published_versions

    if set(published_versions) != expected_gold_tables:
        raise ValueError(
            "Published Gold table inventory mismatch"
        )

    snapshots = {
        table_name.split(".")[-1]: read_delta_snapshot(
            spark,
            table_name,
            version,
        )
        for table_name, version
        in published_versions.items()
    }

    return {
        "batch_id": publication.batch_id,
        "published_at": publication.published_at,
        "published_versions": published_versions,
        "tables": snapshots,
    }