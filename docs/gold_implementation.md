# Phase 4 — Gold Layer Implementation

## 1. Implementation Status

**Technical and Operational Acceptance: Completed**

**Version Control Milestone:** GitHub Push 5 — Completed subsequently

The original Phase 4 publication and acceptance results are preserved below. See Section 24 for the subsequent implementation update.

**Acceptance Date:** December 15, 2026

Phase 4 implements the analytical Gold layer of the Retail CDC Lakehouse using Databricks Free Edition, PySpark, Spark SQL, Delta Lake and Unity Catalog.

The implementation provides dimensional modeling, order-level facts, revenue aggregations, deterministic persistence, version-pinned publication, operational auditing, failure recovery and independent business reconciliation.

## 2. Business Objectives

The Gold layer provides reliable analytical datasets for:

- Customer analytics.
- Product analytics.
- Daily and monthly revenue reporting.
- Order-level transaction analysis.
- Revenue and units-sold analysis.
- Historical analysis of soft-deleted and cancelled orders.
- Consistent consumption of validated analytical releases.

## 3. Architecture

The Gold layer consumes validated Silver customer, product and order datasets.

```text
Silver Layer
    |
    |-- customers
    |-- products
    |-- orders
    |
    v
Version-Pinned Source Snapshots
    |
    v
Gold Transformation and State Preparation
    |
    |-- Customer Dimension
    |-- Product Dimension
    |-- Date Dimension
    |-- Order Fact
    |-- Revenue Aggregations
    |
    v
Deterministic Delta MERGE
    |
    v
Business and Financial Reconciliation
    |
    v
Gold Publication Manifest
    |
    v
Version-Pinned Analytical Consumption
```

The architecture assumes one controlled pipeline writer. Individual Gold table writes are separate Delta transactions.

Cross-table consistency is provided through the publication manifest and version-pinned consumer reads, rather than an assumed multi-table atomic transaction.

## 4. Unity Catalog Organization

Catalog: `retail_poc3`

Source schema: `retail_poc3.silver`

Target schema: `retail_poc3.gold`

Operational metadata schema: `retail_poc3.audit`

All Gold analytical tables are Unity Catalog managed Delta tables.

## 5. Gold Data Model

| Table | Analytical grain | Modeling strategy |
|---|---|---|
| dim_customer | One row per customer | SCD Type 1 |
| dim_product | One row per product | SCD Type 1 |
| dim_date | One row per calendar date | Insert-only calendar extension |
| fact_orders | One row per order | Change-aware persistence |
| agg_daily_revenue | One row per reporting date | Revenue aggregation |
| agg_monthly_revenue | One row per reporting month | Revenue aggregation |
| agg_product_revenue | One row per product represented in orders | Revenue aggregation |
| agg_customer_revenue | One row per customer represented in orders | Revenue aggregation |

Natural business keys are used for customer, product and order entities.

The date dimension uses an integer date key in YYYYMMDD format.

Referential integrity is explicitly validated by the processing application.

Customer email is excluded from the analytical customer dimension because it is not required for the approved reporting scope.

## 6. Business Rules

### Order Amount

Order amount equals order quantity multiplied by the historical order unit price.

The historical order price is preserved independently of the current product price.

### Recognized Revenue

An order contributes recognized revenue only when:

- Order status is COMPLETED.
- The order is not soft-deleted.

All other orders contribute zero recognized revenue.

### Units Sold

Units sold includes quantities from nondeleted COMPLETED orders only.

### Average Order Value

Average order value equals recognized revenue divided by the number of revenue-eligible orders.

The result is rounded to two decimal places using half-up rounding.

When no revenue-eligible orders exist, average order value is NULL.

### Financial Precision

Financial measures use decimal data types rather than floating-point arithmetic.

Gold monetary measures use DECIMAL(38,2).

Aggregation logic includes overflow protection and precision-aware average-order-value calculation.

### Soft Deletes

Soft-deleted orders remain available in the order fact for historical analysis.

Their recognized revenue and units sold are zero.

### Scope

Recognized revenue is an analytical measure based on current order status and order date. Accounting recognition dates, refunds, taxes and financial-period adjustments are outside the current POC scope.

## 7. Implementation Components

| Module | Responsibility |
|---|---|
| src/gold_schemas.py | Explicit Gold schemas, business keys and publication schema |
| src/gold_dimensions.py | Customer, product and date transformations |
| src/gold_facts.py | Order-level facts and financial measures |
| src/gold_aggregations.py | Daily, monthly, product and customer revenue aggregations |
| src/gold_quality.py | Schema, key, referential and financial validation |
| src/gold_persistence.py | Deterministic state preparation and recovery-safe Delta MERGE |
| src/gold_publication.py | Publication identity, lifecycle management and consistent reads |
| src/gold_execution.py | Integrated execution, recovery and operational auditing |
| src/cdc_execution.py | Shared stage-aware audit functions |

Business transformations remain in reusable Python modules.

Notebooks serve as provisioning, validation and execution entry points.

## 8. Deterministic Gold Persistence

Gold persistence reconstructs intended target states using:

- Pinned Silver source versions.
- Pinned starting Gold versions.
- Gold model version.
- Persistent preparation timestamp.

The persistence layer compares the starting, intended and currently persisted states.

Records are classified as:

- Unchanged records.
- Pending planned changes.
- Previously applied planned changes.
- Unexpected conflicting records.
- Invalid state transitions.

Only outstanding valid changes are applied.

Existing creation timestamps are preserved.

Modification timestamps change only when applicable business attributes change.

Date dimension records are insert-only.

Obsolete aggregation groups are removed when they are no longer represented by the intended fact state.

Unexpected target modifications block processing rather than being silently overwritten.

## 9. Gold Publication Strategy

### Design Decision DG06

Gold publication is implemented through:

`retail_poc3.audit.gold_publications`

The publication manifest contains:

| Column | Purpose |
|---|---|
| batch_id | Deterministic logical batch identity |
| model_version | Gold transformation model identifier |
| source_versions | Pinned Silver input versions |
| starting_gold_versions | Original Gold target versions |
| published_versions | Validated analytical snapshot inventory |
| status | Publication lifecycle status |
| prepared_at | Fixed preparation timestamp |
| published_at | Successful publication timestamp |
| updated_at | Latest lifecycle update timestamp |

The deterministic batch identifier is derived from the model version and sorted Silver source-version references.

### Publication Lifecycle

```text
PREPARED
    |
    v
BUILDING
    |
    v
VALIDATED
    |
    v
PUBLISHED
```

An incomplete publication can transition to FAILED and subsequently resume through BUILDING.

A VALIDATED publication can be reverified and published without additional business MERGE operations.

A successfully published release is immutable.

### Consumer Consistency

Consumers capture one published manifest and read all analytical tables using its pinned Delta versions.

Consumers must not independently read the latest versions of all eight tables when cross-table consistency is required.

During an incomplete new release, the previous published release remains readable while its required snapshots remain available.

Unavailable historical snapshots result in failure rather than fallback to unrelated latest-table data.

## 10. Retention Strategy

The Gold analytical tables, publication manifest and relevant Silver source tables use explicitly configured 30-day Delta deleted-file and transaction-log retention settings.

Retention settings support the intended publication recovery and historical-read window but do not constitute a guarantee of snapshot availability.

Operational maintenance must preserve snapshots required by incomplete publications and supported consumer releases.

A Silver regression test encountered the default seven-day retention restriction on historical operational snapshots.

The regression fixture was corrected to reconstruct its initial state from retained Bronze inputs rather than increasing operational retention or disabling safety controls.

## 11. Data Quality and Reconciliation

Gold publication requires successful validation of:

- Explicit column names and data types.
- Required-field completeness.
- Business-key uniqueness.
- Customer, product and date references.
- Source-to-target business-record reconciliation.
- Order amount and recognized revenue accuracy.
- Units-sold accuracy.
- Aggregation-group completeness.
- Average-order-value correctness.
- Creation and modification timestamp integrity.
- Exact published snapshot inventory.

Final publication validation is performed against the candidate Delta versions that consumers will subsequently read.

## 12. Execution Auditing

The implementation reuses:

`retail_poc3.audit.pipeline_runs`

Gold execution records use stage GOLD.

The existing shared audit functions were made stage-aware while preserving their default SILVER_CDC behavior.

Each execution attempt has its own run identifier.

A logical Gold publication can have multiple execution attempts during recovery.

Execution auditing records status, applicable record counts, duration and failure information.

After successful publication, an interrupted execution audit can be repaired without rebuilding the Gold tables.

Unavailable metrics during audit-only recovery remain NULL instead of being fabricated.

Completed unchanged-input replay does not create redundant execution audit records.

## 13. Failure and Recovery Validation

The recovery mechanism was tested using controlled interruptions at multiple processing boundaries.

| Scenario | Validated behavior |
|---|---|
| Failure after intent persistence | Original publication metadata reused |
| Failure after dimension MERGE | Previously applied dimension preserved |
| Failure after fact MERGE | Order state and creation timestamp preserved |
| Failure between aggregation writes | Outstanding changes recovered |
| Interruption after validation | Candidate snapshots reverified |
| Failure after publication | Published status preserved |
| Missing completion audit | Audit repaired without business writes |
| Unexpected target modification | Unsafe recovery blocked |
| Incorrect persisted aggregation | Publication blocked |
| Newer Silver input during recovery | Original pinned inputs used first |
| Nonexistent required Delta version | Processing failed without fallback |
| Historical release consumption | Previous release remained unchanged |

Recovery testing demonstrated one logical recovery batch across six execution attempts:

- Five intentionally failed execution attempts.
- One completed execution attempt.
- No incomplete publication after successful recovery.

The tests used isolated Delta tables and controlled exception injection. Actual infrastructure termination was not tested.

## 14. Automated Test Results

| Validation area | Passed |
|---|---:|
| Customer and product dimensions | 8/8 |
| Date dimension | 8/8 |
| Order fact | 10/10 |
| Revenue aggregations | 12/12 |
| Data quality and reconciliation | 14/14 |
| Deterministic state preparation | 11/11 |
| Delta MERGE persistence | 11/11 |
| Publication lifecycle | 12/12 |
| Shared audit integration | 8/8 |
| Integrated Gold execution | 8/8 |
| Persistent failure recovery | 10/10 |
| Negative recovery | 5/5 |
| Total Gold runtime tests | 117/117 |
| Focused Silver CDC regression | 8/8 |
| Independent operational Gold acceptance | 12/12 |
| Combined cumulative validation | 137/137 |

The combined validation count includes separate categories of tests executed throughout the implementation. It does not represent one fresh execution of the entire regression suite.

Three additional audit interface compatibility checks passed and are not included in the runtime test count.

All reported temporary test resources and acceptance views were cleaned up.

## 15. Silver Regression Fixture Improvement

The original Silver execution regression copied operational table snapshots while expecting the pre-CDC baseline of 500 orders.

After operational CDC processing, the latest Silver order state contained 503 orders.

Historical baseline selection was subsequently blocked by Delta retention restrictions.

The test fixture was redesigned to:

1. Provision empty isolated Silver and audit tables.
2. Copy required Bronze CDC data and source-file processing metadata.
3. Reconstruct the initial Silver state using the existing initial-processing module.
4. Execute the original CDC recovery and replay tests.
5. Verify operational table protection.
6. Clean up isolated test resources.

The reconstructed baseline contained 630 accepted initial records and required 27.19 seconds in the recorded execution.

All eight focused Silver execution regression tests passed after the correction.

No operational Silver data reset or retention-policy relaxation was required.

## 16. Operational Gold Publication

Model version: `gold-v1`

Publication status: PUBLISHED

Publication timestamp: `2026-12-15 19:52:00.587527 UTC`

Batch ID:

```text
21ad92ec94da9084963300e344985be31535ffca155684f9a53549033f33ff44
```

Run ID:

```text
47ea8867-e4bc-4eb9-9ccb-057250c11f08
```

### Published Snapshot Inventory

| Gold table | Record count | Published Delta version |
|---|---:|---:|
| dim_customer | 100 | 3 |
| dim_product | 30 | 3 |
| dim_date | 365 | 3 |
| fact_orders | 503 | 3 |
| agg_daily_revenue | 61 | 3 |
| agg_monthly_revenue | 3 | 3 |
| agg_product_revenue | 30 | 3 |
| agg_customer_revenue | 99 | 3 |
| Total | 1,191 | |

All eight initial persistence operations completed with zero conflicting records and zero invalid state transitions.

The analytical customer aggregation contains 99 customers, while the customer dimension contains 100 customers. Aggregation groups represent customers with associated orders.

## 17. Independent Business Acceptance

| Business metric | Actual validated value |
|---|---:|
| Total orders | 503 |
| Unique orders | 503 |
| Active orders | 500 |
| Soft-deleted orders | 3 |
| Revenue-eligible orders | 138 |
| Total order amount | 154,651.53 |
| Recognized revenue | 42,788.83 |
| Units sold | 457 |
| Total Gold analytical records | 1,191 |

Independent acceptance used SQL expressions against the original pinned Silver snapshots.

Complete business records were compared with the published Gold dimensions, facts and individual aggregation groups.

All 12 operational acceptance criteria passed.

The acceptance verification also confirmed one successful Gold execution audit and one published operational release.

## 18. Operational Replay and Performance

| Metric | Initial execution | Unchanged-input replay |
|---|---:|---:|
| Execution duration | 127.94 seconds | 3.70 seconds |
| Execution result | PUBLISHED | SKIPPED |
| Additional Gold business records applied | 1,191 | 0 |
| Additional publication | 1 | 0 |
| Additional execution audit | 1 | 0 |

The unchanged-input replay retained the original batch identity and all eight published snapshot versions.

No additional Gold business commits occurred during replay.

Automatic OPTIMIZE maintenance commits are distinguished from business-data commits.

The measured replay duration was approximately 97.11% lower than the initial publication duration.

This improvement reflects early exit for an already published batch. It does not establish a general transformation performance improvement or production-scale cost reduction.

## 19. Engineering Decisions and Trade-offs

### Correctness Before Optimization

Complete revenue aggregation recomputation was selected for its correctness and maintainability within the current synthetic workload.

Change-aware Delta MERGE limits unnecessary target writes.

Incremental affected-group aggregation may be evaluated when larger-scale performance evidence justifies the additional complexity.

### Recovery and Performance

The recovery implementation reconstructs deterministic target states and verifies actual persisted records rather than relying solely on status flags.

This introduces additional Spark execution and validation overhead.

Comprehensive recovery tests are intentionally separated from routine pipeline execution.

### Consistent Publication

Manifest-based publication avoids assuming native atomicity across eight independent Delta tables.

Consumers must follow the version-pinned reading contract.

### Shared Auditing

Stage-aware shared audit functions eliminate duplicated auditing implementations.

Focused regression and stage-isolation testing protect existing Silver behavior.

## 20. Notebooks and Test Modules

### Notebooks

- `16_setup_gold`
- `17_validate_gold_transformations`
- `18_run_gold_pipeline`

### Gold Test Modules

- `tests/test_gold_dimensions.py`
- `tests/test_gold_facts.py`
- `tests/test_gold_aggregations.py`
- `tests/test_gold_quality.py`
- `tests/test_gold_persistence.py`
- `tests/test_gold_publication.py`
- `tests/test_gold_execution.py`

The existing `tests/test_cdc_execution.py` module was updated to support reproducible Silver regression baseline reconstruction.

## 21. Known Limitations at Phase 4 Acceptance

- Databricks Free Edition and synthetic datasets.
- Controlled single-writer execution.
- Concurrent-writer behavior is not validated.
- Recovery tests simulate interruption through controlled exceptions.
- Historical snapshot availability depends on Delta retention and maintenance behavior.
- Actual retention-expiry recovery has not been validated.
- Production-scale workload performance is not benchmarked.
- Comprehensive integration tests contain numerous Spark actions and may require significant execution time.
- Full aggregation recomputation may require optimization for larger workloads.
- Operational scheduling, alerting, deployment automation and enterprise security controls remain subject to subsequent phases.

The implementation demonstrates production-oriented engineering practices but does not claim enterprise production readiness.

## 22. Original Phase 4 Acceptance

| Acceptance area | Status |
|---|---|
| Gold dimensional model | PASS |
| Financial business rules | PASS |
| Data quality | PASS |
| Deterministic persistence | PASS |
| Version-pinned publication | PASS |
| Execution auditing | PASS |
| Persistent recovery | PASS |
| Negative recovery protection | PASS |
| Silver regression compatibility | PASS |
| Operational execution | PASS |
| Operational replay | PASS |
| Independent business reconciliation | PASS |
| Implementation documentation | Prepared |
| GitHub Push 5 | Pending at original acceptance; subsequently completed |

Phase 4 technical and operational acceptance is complete.

At original acceptance, final phase closure required documentation review, README update and successful GitHub Push 5. These were subsequently completed.

## 23. Originally Planned Next Phase

Phase 5 — Production Orchestration and Monitoring

Planned focus:

- Pipeline dependency orchestration.
- Parameterized execution.
- Operational monitoring.
- Failure notifications.
- Restart and recovery procedures.
- Execution observability.
- Deployment and environment management.
- Supported CI/CD integration.

## 24. Subsequent Implementation Update — December 23, 2026

The original Phase 4 results remain the historical acceptance baseline. Subsequent operational execution processed an incremental cancellation for order O00001, changing it from COMPLETED to CANCELLED. Its quantity (4) and historical unit price (33.48) were preserved.

### Incremental Publication Evidence

The incremental Gold run published a new batch. Dimensions had no planned changes. The order fact and all four revenue aggregation tables each applied one planned change, with zero conflicting records and zero invalid transitions in the reported execution.

| Business metric | Original Phase 4 baseline | Latest validated value |
|---|---:|---:|
| Total orders | 503 | 503 |
| Unique orders | 503 | 503 |
| Active orders | 500 | 500 |
| Soft-deleted orders | 3 | 3 |
| Revenue-eligible orders | 138 | 137 |
| Total order amount | 154,651.53 | 154,651.53 |
| Recognized revenue | 42,788.83 | 42,654.91 |
| Units sold | 457 | 453 |

The revenue reduction is 133.92 (4 × 33.48). Full aggregation recomputation remains the selected calculation strategy; persistence is change-aware.

### Latest Published Snapshot Inventory

Model version: `gold-v1`

Batch ID:

```text
e71ece89217ab9975d8e9e302677879837ed5a17ec0c10cacaee60eee5bb627b
```

| Gold table | Published Delta version |
|---|---:|
| dim_customer | 3 |
| dim_product | 3 |
| dim_date | 3 |
| fact_orders | 4 |
| agg_daily_revenue | 4 |
| agg_monthly_revenue | 5 |
| agg_product_revenue | 4 |
| agg_customer_revenue | 4 |

Workflow run `129495197722514` on December 23, 2026 returned `SKIPPED: BATCH_ALREADY_PUBLISHED` for Gold. The existing batch ID and all eight published versions were retained. Publication lifecycle validation passed 5/5 and final business validation passed 8/8.

Workflow orchestration, failure notifications and declarative bundle-managed dev deployment have been validated since Phase 4 acceptance. Scheduling, automated multi-environment CI/CD, comprehensive enterprise security, concurrent writers and enterprise-scale performance remain outside the validated scope.

The [final acceptance report](final_acceptance.md) is the authoritative project-level record of the latest validated business results. See also the [production readiness assessment](production_readiness.md).

## 25. Engineering Principle

**Simplicity first. Correctness always. Optimization based on evidence.**
