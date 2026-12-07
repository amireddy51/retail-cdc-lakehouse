"""Replay-safe Bronze ingestion for immutable source files."""

import hashlib
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from src.csv_validator import parse_record
from src.type_validator import validate_and_cast


def calculate_file_hash(file_path):
    """Calculate SHA-256 without loading the entire file into memory."""
    digest = hashlib.sha256()

    with Path(file_path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def read_source(spark, file_path, schema):
    """Read source records without silently discarding repeated headers."""
    columns = schema.fieldNames()

    with Path(file_path).open(
        "r", encoding="utf-8", newline=""
    ) as source:
        header = source.readline().rstrip("\r\n")

    if not header or parse_record(header) != tuple(columns):
        raise ValueError(f"Invalid source header: {file_path}")

    source_df = spark.read.text(str(file_path))

    header_count = (
        source_df
        .filter(F.col("value") == F.lit(header))
        .limit(2)
        .count()
    )

    if header_count != 1:
        raise ValueError(
            f"Missing or repeated source header: {file_path}"
        )

    def parse_line(value):
        fields = parse_record(value)

        if len(fields) != len(columns):
            raise ValueError("Source record field count mismatch.")

        return list(fields)

    parse_udf = F.udf(
        parse_line,
        ArrayType(StringType()),
    )

    raw_df = (
        source_df
        .filter(F.col("value") != F.lit(header))
        .select(parse_udf(F.col("value")).alias("fields"))
        .select(
            *[
                F.col("fields").getItem(index).alias(name)
                for index, name in enumerate(columns)
            ]
        )
    )

    return validate_and_cast(raw_df, schema)


def enrich_records(df, source_file):
    """Attach deterministic record fingerprints and ingestion metadata."""
    source_columns = df.columns

    record_payload = F.to_json(
        F.struct(*[F.col(name) for name in source_columns]),
        options={
            "ignoreNullFields": "false",
            "timeZone": "UTC",
        },
    )

    return (
        df.withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_record_hash", F.sha2(record_payload, 256))
    )


def reconcile_file(spark, target_table, source_file, expected_df):
    """Compare committed records, including duplicate occurrences."""
    columns = expected_df.columns

    actual_df = (
        spark.table(target_table)
        .filter(F.col("_source_file") == source_file)
        .select(*columns)
    )

    missing = expected_df.exceptAll(actual_df).limit(1).count()
    unexpected = actual_df.exceptAll(expected_df).limit(1).count()

    if missing or unexpected:
        raise RuntimeError(
            f"Source-to-target reconciliation failed: {source_file}"
        )


def ingest_file(
    spark,
    file_path,
    source_file,
    dataset,
    schema,
    target_table,
    audit_table,
    run_id,
):
    """Ingest one immutable source file with persistent recovery state."""
    content_hash = calculate_file_hash(file_path)

    audit_records = (
        spark.table(audit_table)
        .filter(
            (F.col("dataset") == dataset)
            & (F.col("source_file") == source_file)
        )
        .limit(2)
        .collect()
    )

    if len(audit_records) > 1:
        raise RuntimeError(f"Duplicate audit identity: {source_file}")

    previous = audit_records[0] if audit_records else None

    if previous and previous.content_hash != content_hash:
        raise ValueError(f"Immutable source content changed: {source_file}")

    typed_df = read_source(spark, file_path, schema)
    bronze_df = enrich_records(typed_df, source_file)

    comparison_columns = schema.fieldNames() + [
        "_source_file",
        "_record_hash",
    ]

    expected_df = bronze_df.select(*comparison_columns)
    row_count = expected_df.count()

    if calculate_file_hash(file_path) != content_hash:
        raise RuntimeError(f"Source changed during processing: {source_file}")

    def update_audit(status):
        spark.sql(
            f"""
            MERGE INTO {audit_table} AS target
            USING (
                SELECT
                    :dataset AS dataset,
                    :source_file AS source_file,
                    :content_hash AS content_hash,
                    :status AS status,
                    CAST(:row_count AS BIGINT) AS row_count,
                    :run_id AS run_id,
                    CASE
                        WHEN :status = 'COMPLETED'
                        THEN current_timestamp()
                        ELSE CAST(NULL AS TIMESTAMP)
                    END AS processed_at
            ) AS source
            ON target.dataset = source.dataset
               AND target.source_file = source.source_file
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """,
            args={
                "dataset": dataset,
                "source_file": source_file,
                "content_hash": content_hash,
                "status": status,
                "row_count": row_count,
                "run_id": run_id,
            },
        )

    if previous and previous.status == "COMPLETED":
        reconcile_file(
            spark, target_table, source_file, expected_df
        )
        return {"status": "SKIPPED", "row_count": row_count}

    update_audit("PROCESSING")

    try:
        existing = (
            spark.table(target_table)
            .filter(F.col("_source_file") == source_file)
            .limit(1)
            .count()
        )

        if existing:
            reconcile_file(
                spark, target_table, source_file, expected_df
            )
        elif row_count:
            bronze_df.write.format("delta").mode("append").saveAsTable(
                target_table
            )

            reconcile_file(
                spark, target_table, source_file, expected_df
            )

        update_audit("COMPLETED")

    except Exception:
        update_audit("FAILED")
        raise

    return {"status": "COMPLETED", "row_count": row_count}