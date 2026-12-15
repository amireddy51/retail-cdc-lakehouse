# Step 47.6.1 — Gold Publication Integration Tests
# Purpose: Validate persistent publication, recovery and snapshot consistency.

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F

from src.gold_schemas import (
    GOLD_PUBLICATION_SCHEMA,
    GOLD_TABLE_SCHEMAS,
)

from src.gold_publication import (
    build_gold_batch_id,
    prepare_gold_publication,
    read_gold_publication,
    transition_gold_publication,
    find_incomplete_gold_publication,
    read_latest_gold_publication,
    read_published_gold,
)


def run_gold_publication_tests(spark, catalog):
    """Execute isolated publication lifecycle integration tests."""

    if catalog != "retail_poc3":
        raise ValueError("Tests restricted to POC-3")

    results = []

    namespace = (
        f"{catalog}.gold_pub_test_{uuid4().hex[:12]}"
    )

    publication_table = f"{namespace}.gold_publications"

    gold_names = {
        name: f"{namespace}.{name}"
        for name in GOLD_TABLE_SCHEMAS
    }

    expected_gold_tables = set(gold_names.values())

    # Synthetic source versions for manifest testing.
    # No operational Silver tables are modified.

    source_versions = {
        f"{namespace}.customers": 1,
        f"{namespace}.products": 1,
        f"{namespace}.orders": 1,
    }

    model_version = "1.0.0"

    def check(name, condition):

        if not condition:
            raise AssertionError(f"{name}: FAIL")

        results.append(name)
        print(f"{len(results)}. {name}: PASS")

    def expect_failure(action, expected_message):

        try:
            action()

        except ValueError as exc:

            if expected_message not in str(exc):
                raise AssertionError(
                    f"Unexpected failure: {exc}"
                ) from exc

            return True

        return False

    def create_table(table, schema):

        columns = ", ".join(
            f"`{field.name}` {field.dataType.simpleString()}"
            + ("" if field.nullable else " NOT NULL")
            for field in schema.fields
        )

        spark.sql(
            f"""
            CREATE TABLE {table} ({columns})
            USING DELTA
            """
        ).collect()

    def latest_version(table):

        return int(
            spark.sql(
                f"DESCRIBE HISTORY {table} LIMIT 1"
            ).first()["version"]
        )

    def gold_versions():

        return {
            table: latest_version(table)
            for table in gold_names.values()
        }

    def no_business_commits(before_version):

        return (
            spark.sql(
                f"DESCRIBE HISTORY {publication_table}"
            )
            .filter(
                (F.col("version") > before_version)
                & ~F.col("operation").eqNullSafe(
                    F.lit("OPTIMIZE")
                )
            )
            .limit(1)
            .count() == 0
        )

    def transition(batch_id, status, versions=None):

        return transition_gold_publication(
            spark,
            publication_table,
            batch_id,
            status,
            versions,
        )

    def read_release():

        return read_published_gold(
            spark,
            publication_table,
            expected_gold_tables,
        )

    def customer_city(release):

        return (
            release["tables"]["dim_customer"]
            .select("city")
            .first()["city"]
        )

    print("=" * 60)
    print("GOLD PUBLICATION INTEGRATION TESTS")
    print("=" * 60)

    spark.sql(f"CREATE SCHEMA {namespace}").collect()

    try:

        # Provision isolated publication and Gold tables.

        create_table(
            publication_table,
            GOLD_PUBLICATION_SCHEMA,
        )

        for table_name, schema in GOLD_TABLE_SCHEMAS.items():

            create_table(
                gold_names[table_name],
                schema,
            )

        timestamp = datetime(
            2026, 1, 1, tzinfo=timezone.utc
        )

        customer_table = gold_names["dim_customer"]

        customer = spark.createDataFrame(
            [
                (
                    "C001",
                    "Customer One",
                    "Dallas",
                    "TX",
                    timestamp,
                    timestamp,
                    timestamp,
                ),
            ],
            schema=GOLD_TABLE_SCHEMAS["dim_customer"],
        )

        customer.write.mode("append").saveAsTable(
            customer_table
        )

        initial_versions = gold_versions()

        # Test 1 — Deterministic batch identity.

        batch_id = build_gold_batch_id(
            model_version,
            source_versions,
        )

        reversed_versions = dict(
            reversed(list(source_versions.items()))
        )

        next_source_versions = {
            **source_versions,
            f"{namespace}.orders": 2,
        }

        check(
            "Deterministic publication batch identity",
            batch_id == build_gold_batch_id(
                model_version,
                reversed_versions,
            )
            and batch_id != build_gold_batch_id(
                model_version,
                next_source_versions,
            )
            and batch_id != build_gold_batch_id(
                "2.0.0",
                source_versions,
            ),
        )

        # Test 2 — Invalid source snapshot inventory.

        check(
            "Invalid source snapshot inventory rejection",
            expect_failure(
                lambda: build_gold_batch_id(
                    model_version,
                    {
                        f"{namespace}.customers": 1,
                        f"{namespace}.products": 1,
                    },
                ),
                "Gold publication snapshot inventory mismatch",
            ),
        )

        # Test 3 — No release before successful publication.

        check(
            "Unpublished Gold release access protection",
            expect_failure(
                read_release,
                "No published Gold release is available",
            ),
        )

        # Test 4 — Persistent publication preparation.

        prepared = prepare_gold_publication(
            spark,
            publication_table,
            model_version,
            source_versions,
            initial_versions,
        )

        incomplete = find_incomplete_gold_publication(
            spark,
            publication_table,
        )

        check(
            "Persistent preparation and recovery discovery",
            prepared.batch_id == batch_id
            and prepared.status == "PREPARED"
            and prepared.source_versions == source_versions
            and prepared.starting_gold_versions
                == initial_versions
            and prepared.prepared_at is not None
            and prepared.published_versions is None
            and incomplete == prepared,
        )

        # Test 5 — Replay preserves original recovery metadata.

        before_version = latest_version(publication_table)

        changed_starting_versions = {
            table: version + 1
            for table, version in initial_versions.items()
        }

        replayed = prepare_gold_publication(
            spark,
            publication_table,
            model_version,
            source_versions,
            changed_starting_versions,
        )

        check(
            "Preparation replay without additional business commit",
            replayed == prepared
            and no_business_commits(before_version),
        )

        # Test 6 — Block overlapping batches and invalid transitions.

        before_version = latest_version(publication_table)

        check(
            "Incomplete publication and invalid transition protection",
            expect_failure(
                lambda: prepare_gold_publication(
                    spark,
                    publication_table,
                    model_version,
                    next_source_versions,
                    initial_versions,
                ),
                "An incomplete Gold publication requires recovery",
            )
            and expect_failure(
                lambda: transition(
                    batch_id,
                    "PUBLISHED",
                    initial_versions,
                ),
                "Invalid Gold publication transition",
            )
            and no_business_commits(before_version),
        )

        # Test 7 — Recover FAILED publication.

        transition(batch_id, "BUILDING")
        transition(batch_id, "FAILED")

        failed = find_incomplete_gold_publication(
            spark,
            publication_table,
        )

        recovered = transition(
            batch_id,
            "BUILDING",
        )

        check(
            "Failed publication recovery preserves original intent",
            failed.status == "FAILED"
            and recovered.status == "BUILDING"
            and recovered.prepared_at == prepared.prepared_at
            and recovered.source_versions
                == prepared.source_versions
            and recovered.starting_gold_versions
                == prepared.starting_gold_versions,
        )

        # Test 8 — Reject incomplete publication snapshot map.

        transition(batch_id, "VALIDATED")

        incomplete_versions = {
            table: version
            for table, version in initial_versions.items()
            if table != gold_names["fact_orders"]
        }

        before_version = latest_version(publication_table)

        check(
            "Incomplete published snapshot inventory rejection",
            expect_failure(
                lambda: transition(
                    batch_id,
                    "PUBLISHED",
                    incomplete_versions,
                ),
                "Gold publication snapshot inventory mismatch",
            )
            and no_business_commits(before_version),
        )

        # Test 9 — First successful release and snapshot access.
        # This tests metadata behavior, not financial validation.

        published = transition(
            batch_id,
            "PUBLISHED",
            initial_versions,
        )

        release_a = read_release()

        expected_counts = {
            name: int(name == "dim_customer")
            for name in GOLD_TABLE_SCHEMAS
        }

        actual_counts = {
            name: dataframe.count()
            for name, dataframe in release_a["tables"].items()
        }

        check(
            "Successful publication and eight-table snapshot access",
            published.status == "PUBLISHED"
            and published.published_at is not None
            and published.published_versions == initial_versions
            and release_a["batch_id"] == batch_id
            and actual_counts == expected_counts
            and customer_city(release_a) == "Dallas"
            and find_incomplete_gold_publication(
                spark,
                publication_table,
            ) is None,
        )

        # Test 10 — Published release immutability and replay.

        before_version = latest_version(publication_table)

        replayed_publication = transition(
            batch_id,
            "PUBLISHED",
            initial_versions,
        )

        modified_versions = {
            **initial_versions,
            customer_table: initial_versions[customer_table] + 1,
        }

        check(
            "Published release immutability and replay protection",
            replayed_publication == published
            and expect_failure(
                lambda: transition(
                    batch_id,
                    "PUBLISHED",
                    modified_versions,
                ),
                "Published Gold snapshot is immutable",
            )
            and expect_failure(
                lambda: transition(batch_id, "BUILDING"),
                "Invalid Gold publication transition",
            )
            and expect_failure(
                lambda: transition(batch_id, "FAILED"),
                "Invalid Gold publication transition",
            )
            and no_business_commits(before_version),
        )

        # Prepare a second release.

        prepared_b = prepare_gold_publication(
            spark,
            publication_table,
            model_version,
            next_source_versions,
            gold_versions(),
        )

        transition(
            prepared_b.batch_id,
            "BUILDING",
        )

        # Simulate an incomplete multi-table Gold build.

        spark.sql(
            f"""
            UPDATE {customer_table}
            SET city = 'Irving',
                _updated_at = current_timestamp()
            WHERE customer_id = 'C001'
            """
        ).collect()

        # Test 11 — Previous release remains consistent.

        release_during_build = read_release()

        current_city = (
            spark.table(customer_table)
            .select("city")
            .first()["city"]
        )

        check(
            "Previous published release remains readable during build",
            current_city == "Irving"
            and release_during_build["batch_id"] == batch_id
            and release_during_build["published_versions"]
                == initial_versions
            and customer_city(release_during_build) == "Dallas"
            and find_incomplete_gold_publication(
                spark,
                publication_table,
            ).batch_id == prepared_b.batch_id,
        )

        # Test 12 — Publish the new release.
        # Existing consumers remain pinned to their original release.

        transition(
            prepared_b.batch_id,
            "VALIDATED",
        )

        final_versions = gold_versions()

        published_b = transition(
            prepared_b.batch_id,
            "PUBLISHED",
            final_versions,
        )

        release_b = read_release()

        latest = read_latest_gold_publication(
            spark,
            publication_table,
        )

        original_manifest = read_gold_publication(
            spark,
            publication_table,
            batch_id,
        )

        check(
            "New release visibility and existing consumer isolation",
            published_b.status == "PUBLISHED"
            and latest.batch_id == prepared_b.batch_id
            and release_b["batch_id"] == prepared_b.batch_id
            and release_b["published_versions"] == final_versions
            and customer_city(release_b) == "Irving"
            and customer_city(release_a) == "Dallas"
            and original_manifest == published
            and find_incomplete_gold_publication(
                spark,
                publication_table,
            ) is None,
        )

    finally:

        spark.sql(
            f"DROP SCHEMA {namespace} CASCADE"
        ).collect()

        print("Isolated test schema cleanup: COMPLETED")

    print("\n" + "=" * 60)
    print("GOLD PUBLICATION TEST SUMMARY")
    print("=" * 60)

    print("Total tests: 12")
    print(f"Passed: {len(results)}")
    print("Failed: 0")

    print(
        f"GOLD PUBLICATION TESTS: "
        f"{len(results)}/12 PASS"
    )

    return {
        "total": 12,
        "passed": len(results),
        "failed": 0,
    }