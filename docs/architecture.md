# Retail CDC Lakehouse — Technical Architecture

**Project:** POC-3 — Retail CDC Lakehouse
**Version:** 1.0
**Status:** Proposed — Pending technical approval
**Platform:** Databricks Free Edition

## 1. Architecture Objective

Build a reliable, maintainable and production-oriented retail data pipeline that processes initial and incremental source data and delivers accurate analytical datasets.

The architecture prioritizes simplicity, correctness, modularity, operational reliability and measurable performance.

## 2. Technology Stack

| Technology | Responsibility |
|---|---|
| Databricks | Data engineering platform |
| Apache Spark | Distributed data processing |
| PySpark | Pipeline transformations and business logic |
| Spark SQL | Data analysis and reconciliation |
| Delta Lake | Transactional table storage |
| Unity Catalog | Data organization and governance |
| Unity Catalog Volumes | Source file storage |
| Python | Configuration, reusable functions and control logic |
| Pytest | Automated testing where supported |
| Lakeflow Jobs | Pipeline orchestration |
| GitHub | Source control and collaboration |
| GitHub Actions | Automated code checks and supported tests |

## 3. Logical Data Flow

Source Files → Landing → Bronze → Silver → Gold → Analytics

Shared capabilities across the pipeline:

- Configuration management
- Data contracts
- Data quality
- Operational auditing
- Error handling
- Security and governance
- Performance monitoring

Automated tests remain separate from routine pipeline execution.

## 4. Unity Catalog Organization

Proposed catalog: retail_poc3

| Schema | Responsibility |
|---|---|
| landing | Source file volumes |
| bronze | Raw ingested records |
| silver | Validated business entities |
| gold | Analytical tables |
| audit | Operational metadata and quarantine records |

Use fully qualified table names:

catalog.schema.table

Environment-specific catalog and schema names must be managed through configuration.

## 5. Landing Layer

Store synthetic source files in a Unity Catalog managed volume.

Proposed volume:

/Volumes/retail_poc3/landing/source_files/

Directory organization:

- initial/
- cdc/
- test_cases/

Source files are treated as immutable inputs.

Files must not be silently overwritten or modified after ingestion.

## 6. Bronze Layer

### Responsibilities

- Read source files using defined schemas.
- Preserve source records.
- Capture source file and ingestion metadata.
- Support replay-safe ingestion.
- Detect malformed input according to the data contract.

### Proposed Tables

| Table | Purpose |
|---|---|
| customers_raw | Raw customer records |
| products_raw | Raw product records |
| orders_raw | Initial order records |
| orders_cdc_raw | Incremental order events |

### Design Principles

- Avoid business transformations in Bronze.
- Preserve original source values.
- Use managed Delta tables.
- Prevent duplicate ingestion using defined source identities.
- Avoid unnecessary partitioning for small datasets.

## 7. Silver Layer

### Responsibilities

- Validate business fields.
- Standardize data types and values.
- Validate customer and product references.
- Detect duplicate and conflicting events.
- Process CDC events deterministically.
- Maintain current business state.
- Preserve soft-deleted orders.
- Quarantine rejected records.

### Proposed Tables

| Table | Purpose |
|---|---|
| customers | Validated customer state |
| products | Validated product state |
| orders | Current order state including soft deletes |

### Processing Approach

Use PySpark transformations and Delta MERGE for the core batch CDC implementation.

CDC ordering, duplicate detection, event conflicts and recovery semantics must be defined before implementing the MERGE.

Do not rely on input file order or ingestion timestamps to determine business event order.

## 8. Gold Layer

### Responsibilities

- Build analytical dimensions.
- Maintain an order-level fact table.
- Apply approved revenue rules.
- Generate business aggregations.
- Reconcile analytical results.

### Proposed Tables

| Table | Grain |
|---|---|
| dim_customer | One row per customer |
| dim_product | One row per product |
| dim_date | One row per calendar date |
| fact_orders | One row per order |
| agg_daily_revenue | One row per reporting date |
| agg_monthly_revenue | One row per reporting month |
| agg_product_revenue | One row per product with orders |
| agg_customer_revenue | One row per customer with orders |

Customer and product dimensions use SCD Type 1.

The date dimension uses insert-only calendar extension.

Revenue uses historical order prices and includes only nondeleted COMPLETED orders.

Incremental aggregation must account for both previous and new affected business groups when an order changes.

Full recomputation may be used initially when it is simpler and appropriate for the workload. Incremental optimization must be justified through correctness and performance evidence.

## 9. Operational Metadata

Proposed audit tables:

| Table | Responsibility |
|---|---|
| pipeline_runs | Pipeline execution status and metrics |
| processed_files | Source file processing state |
| rejected_records | Invalid records and rejection reasons |
| cdc_event_ledger | Event identity and processing outcome |

The final audit contracts must define keys, lifecycle states and recovery behavior.

Audit tables must serve actual operational requirements rather than duplicate business data unnecessarily.

## 10. Software Architecture

Reusable processing logic belongs in Python modules under src/.

Notebooks serve as focused execution entry points.

Configuration belongs under config/.

Automated tests belong under tests/.

Deployment definitions belong under resources/.

Technical documentation belongs under docs/.

Business rules must have a clearly identifiable implementation location.

Do not duplicate shared logic across notebooks.

## 11. Pipeline Execution

Proposed task dependencies:

Environment Setup → Bronze Ingestion → Silver Processing → Gold Processing → Final Validation

Environment setup is a provisioning activity and should not be repeated during every scheduled pipeline run.

Each processing task must:

- Load required configuration.
- Read its required inputs.
- Execute its defined business transformations.
- Perform necessary runtime validation.
- Persist results.
- Record operational metrics.
- Report meaningful failures.

Comprehensive regression tests run independently.

## 12. Reliability and Recovery

The initial implementation assumes one controlled pipeline writer.

Processing must be replay-safe at the business-data level.

Recovery must use persistent state rather than notebook-session variables.

Delta Lake provides atomic transactions at the individual table level. The architecture must not assume that writes across multiple tables are automatically atomic.

The publication and recovery design must define how incomplete multi-table processing is detected and resolved before downstream consumption.

## 13. Security and Governance

- Use Unity Catalog managed tables and volumes.
- Apply least-privilege access where supported.
- Use synthetic data only.
- Do not commit credentials or secrets.
- Avoid unnecessary personal information in logs.
- Maintain clear ownership and naming conventions.
- Validate available lineage and governance capabilities.

Enterprise-only security capabilities will be documented as limitations rather than claimed as implemented.

## 14. Performance Architecture

- Prefer native Spark SQL and DataFrame functions.
- Avoid unbounded driver-side collections.
- Minimize repeated scans and Spark actions.
- Validate join cardinality.
- Avoid unnecessary Python UDFs.
- Deduplicate MERGE source keys.
- Avoid unnecessary writes.
- Avoid premature partitioning, caching or clustering.
- Inspect execution plans and available query profiles.
- Benchmark before introducing performance optimizations.

Performance decisions must be supported by measured evidence.

## 15. Testing Architecture

| Test Type | Purpose |
|---|---|
| Unit | Validate individual business rules and functions |
| Integration | Validate Spark transformations and Delta operations |
| Regression | Protect previously accepted behavior |
| End-to-End | Validate the complete business data flow |
| Recovery | Validate restart and replay behavior |
| Performance | Evaluate execution efficiency and scalability |

Tests must use isolated datasets and tables where persistent writes are required.

Runtime data quality checks must remain focused on protecting pipeline correctness.

## 16. Deployment and Version Control

GitHub is the source of truth for code, configuration and documentation.

Changes must undergo review before phase acceptance.

Use meaningful commits and maintain reproducible implementation instructions.

CI/CD automation will be introduced according to supported platform capabilities.

## 17. Architecture Decisions

| ID | Decision | Rationale |
|---|---|---|
| ADR01 | Medallion architecture | Separate raw, validated and analytical data |
| ADR02 | Managed Delta tables | Transactional storage and governance |
| ADR03 | Batch-first processing | Controlled implementation and validation |
| ADR04 | Custom Delta MERGE for core CDC | Understand and demonstrate CDC mechanics |
| ADR05 | Reusable Python modules | Maintainability and testability |
| ADR06 | Independent test suites | Avoid repeated regression overhead |
| ADR07 | Single controlled writer | Simplify initial concurrency and recovery |
| ADR08 | Evidence-based optimization | Avoid premature engineering complexity |
| ADR09 | Synthetic datasets | Protect privacy and enable reproducible tests |

## 18. Platform Constraints

Databricks Free Edition has compute quotas and feature limitations.

All implementation APIs and deployment capabilities must be verified against the available environment.

The project demonstrates production engineering practices but does not claim enterprise production readiness, guaranteed availability or unrestricted scalability.

## 19. Architecture Acceptance

Before implementation begins:

- Business requirements must be approved.
- Source and target data contracts must be finalized.
- CDC edge cases must be defined.
- Recovery and publication behavior must be documented.
- Engineering standards must be approved.
- Testing and performance strategy must be established.

Implementation status: Not started.

Architecture approval: Pending.