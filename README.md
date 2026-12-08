# Retail CDC Lakehouse

A production-oriented retail data engineering project using Databricks, Apache Spark, PySpark, Delta Lake and Unity Catalog.

## 1. Project Overview

This project demonstrates the end-to-end design and implementation of a retail analytics lakehouse that processes initial source datasets and incremental order changes.

The primary objective is to deliver accurate, reliable and maintainable analytical datasets while applying practical data engineering standards.

## 2. Business Problem

Retail orders change continuously through creation, modification, completion, cancellation and deletion.

Duplicate events, late-arriving records, invalid data and processing failures can produce inaccurate order information and revenue metrics.

This project addresses these challenges through controlled ingestion, deterministic CDC processing, data quality validation, replay-safe processing and analytical modeling.

## 3. Business Objectives

- Centralize retail source data.
- Maintain accurate current order state.
- Process incremental changes reliably.
- Prevent duplicate transactions and revenue.
- Preserve historical traceability.
- Deliver reliable analytical datasets.
- Support operational monitoring and recovery.
- Evaluate processing performance and scalability.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Implementation platform |
| Apache Spark | Distributed data processing |
| PySpark | Data transformations |
| Spark SQL | Analytical queries and validation |
| Delta Lake | Transactional storage |
| Unity Catalog | Data governance |
| Python | Reusable processing modules |
| Pytest | Automated testing where supported |
| Lakeflow Jobs | Pipeline orchestration |
| GitHub | Source control |
| GitHub Actions | Planned CI automation |

## 5. Logical Architecture

Source Files → Landing → Bronze → Silver → Gold → Analytics

### Landing

Stores immutable synthetic source files.

### Bronze

Preserves source records and ingestion metadata with replay-safe ingestion.

### Silver

Maintains validated business entities, deterministic CDC processing, soft deletes and rejected-record handling.

### Gold

Provides dimensional models, order facts and reconciled revenue aggregations.

### Cross-Cutting Capabilities

Configuration, governance, data quality, auditing, recovery, testing, orchestration and performance monitoring.

## 6. Core Business Rules

- Each order has a unique business identifier.
- CDC event sequence is the primary ordering attribute.
- Event timestamp is the secondary ordering attribute.
- Duplicate events must not duplicate business effects.
- Stale events must not overwrite newer state.
- Conflicting events must be quarantined.
- Deleted orders are preserved through soft deletes.
- Only nondeleted COMPLETED orders contribute to revenue.
- Revenue uses historical order unit prices.
- Financial calculations use decimal arithmetic.
- Aggregated revenue must reconcile with the order fact table.

## 7. Repository Organization

| Directory | Responsibility |
|---|---|
| docs/ | Requirements, architecture and engineering documentation |
| config/ | Environment and pipeline configuration |
| src/ | Reusable Python and PySpark implementation |
| notebooks/ | Focused pipeline execution entry points |
| tests/ | Independent automated tests |
| data/ | Synthetic sample datasets |
| resources/ | Job and deployment definitions |

Directories and implementation files will be populated progressively as required.

## 8. Project Documentation

- [Business Requirements](docs/bussines_req.md)
- [Technical Architecture](docs/architecture.md)
- [Data Contracts](docs/data_contracts.md)
- [CDC and Recovery Design](docs/cdc_recovery_design.md)
- [Engineering Standards](docs/engineering_standards.md)
- [Phase 1 — Foundation Implementation](docs/foundation_implementation.md)
- [Phase 2 — Bronze Implementation](docs/bronze_implementation.md)

## 9. Implementation Roadmap

| Phase | Focus | Git Milestone | Status |
|---|---|---|---|
| 0 | Requirements and engineering blueprint | Push 1 | Committed |
| 1 | Environment and governance foundation | Push 2 | Completed |
| 2 | Bronze ingestion | Push 3 | Technical acceptance passed; Git delivery pending |
| 3 | Silver validation and CDC | Push 4 | Next |
| 4 | Gold modeling and analytics | Push 5 | Pending |
| 5 | Orchestration and production operations | Push 6 | Pending |
| 6 | Advanced processing and optimization | Push 7 | Pending |
| 7 | Final acceptance and architecture review | Push 8 | Pending |

## 10. Engineering Principles

The implementation follows:

- Simplicity and maintainability.
- Separation of concerns.
- Reusable business logic.
- Explicit data contracts.
- Independent automated testing.
- Replay-safe processing.
- Persistent recovery state.
- Evidence-based performance optimization.
- Security and governance by design.

## 11. Testing and Performance

Testing will cover business rules, integration, regression, negative scenarios, idempotency, recovery and end-to-end reconciliation.

Performance benchmarks will be introduced progressively using reproducible synthetic workloads.

Optimization decisions will be based on measured execution evidence rather than assumptions.

## 12. Phase Acceptance

Each implementation phase requires applicable acceptance across:

- Functional correctness.
- Technical code quality.
- Performance.
- Operational reliability.
- Documentation and version control.

Generated code and successful notebook execution alone do not establish phase acceptance.

## 13. Open Design Items

| Phase | Description | Status |
|---|---|---|
| Phase 0 | Business Requirements and Architecture | Completed |
| Phase 1 | Environment and Foundation | Completed |
| Phase 2 | Bronze — Raw Data Ingestion | Technical Acceptance Completed |
| Phase 3 | Silver — CDC and Data Quality | Technical Acceptance Completed |
| Phase 4 | Gold — Revenue Analytics and Data Modeling | Next |
| Phase 5 | Production Orchestration and Monitoring | Planned |
| Phase 6 | Advanced Processing and Optimization | Planned |
| Phase 7 | Final Acceptance and Technical Review | Planned |

Open design items must be resolved before implementing the affected components.

## 14. Current Project Status

Phase 0 — Engineering blueprint committed.

Phase 1 — Environment and governance foundation completed.

Phase 2 — Bronze implementation and technical acceptance completed.

- Six source files successfully processed.
- 645 Bronze records independently reconciled.
- Idempotent replay verified.
- Persistent file-level and run-level auditing validated.
- Four controlled recovery acceptance tests passed.
- Isolated test resources successfully removed.
- Implementation documentation completed.

GitHub Push 3 is pending. Phase 3 — Silver validation and CDC is the next implementation milestone.

## 15. Platform Constraints

This project uses Databricks Free Edition and synthetic datasets.

It demonstrates production-oriented engineering practices within available platform capabilities.

It does not claim enterprise production readiness, guaranteed availability, unrestricted scalability or verified enterprise cost savings.

## 16. License

MIT License, subject to the repository license file.

## Project Implementation Status

| Phase | Description | Status |
|---|---|---|
| Phase 0 | Business Requirements and Architecture | Blueprint committed; design questions tracked |
| Phase 1 | Environment and Foundation | Completed |
| Phase 2 | Bronze — Raw Data Ingestion | Technical acceptance passed; Git delivery pending |
| Phase 3 | Silver — CDC and Data Quality | Next |
| Phase 4 | Gold — Revenue Analytics and Data Modeling | Planned |
| Phase 5 | Production Orchestration and Monitoring | Planned |
| Phase 6 | Advanced Processing and Optimization | Planned |
| Phase 7 | Final Acceptance and Technical Review | Planned |

## Phase 1 — Foundation Implementation

### Completed Deliverables

- Databricks Free Edition environment validation.
- Dedicated Unity Catalog catalog: `retail_poc3`.
- Landing, Bronze, Silver, Gold and Audit schemas.
- Managed source volume and directory organization.
- Centralized JSON environment configuration.
- Reusable Python configuration loader.
- Deterministic synthetic source data generator.
- Independent source contract validation.
- Source overwrite protection testing.
- Foundation implementation documentation.

### Source Data Reconciliation

| Dataset | Records |
|---|---:|
| Customers | 100 |
| Products | 30 |
| Initial Orders | 500 |
| CDC Batch 001 | 5 |
| CDC Batch 002 | 5 |
| CDC Batch 003 | 5 |
| **Total** | **645** |

### Validation Summary

| Validation | Result |
|---|---|
| Environment and governance foundation | PASS |
| Configuration loading | PASS |
| Source generation | PASS |
| Source record reconciliation | PASS |
| Baseline source contract validation | PASS |
| Baseline CDC state simulation | PASS |
| Source overwrite protection | PASS |

Foundation acceptance: 13 acceptance criteria passed with zero reported failures.

### Expected CDC Outcomes

- Final unique orders: 503
- Active orders: 500
- Soft-deleted orders: 3

These are validated baseline simulation results, not persisted Silver table results.

### Engineering Approach

- Configuration-driven development.
- Separation of responsibilities.
- Reusable Python modules.
- Independent validation.
- Appropriate compute selection.
- Incremental implementation with phase-level acceptance gates.
- Git-based version control.

### Documentation

Detailed implementation evidence, engineering decisions and known limitations are available in [Phase 1 — Foundation Implementation](docs/foundation_implementation.md).

### Current Limitations

At the Phase 1 acceptance milestone, production-scale performance, concurrent execution, failure recovery, negative CDC scenarios and automated orchestration remained subject to subsequent implementation and testing. Phase 2 subsequently validated controlled file-level recovery as documented below.

### Subsequent Milestone (Phase 1 Handoff)

Phase 2 — Bronze Layer Implementation (technical acceptance now completed):

- Explicit PySpark schemas.
- Source file ingestion.
- Unity Catalog managed Delta tables.
- Ingestion metadata.
- File-level reconciliation.
- Replay-safe ingestion.
- Independent acceptance testing.

## Phase 2 — Bronze Layer

**Status:** Technical Acceptance Completed — GitHub Delivery Pending

### Implementation Highlights

- Configuration-driven Bronze ingestion.
- Explicit source schemas and strict CSV validation.
- Controlled data-type conversion and decimal precision validation.
- Unity Catalog managed Delta tables.
- Deterministic record fingerprints and source traceability.
- Persistent file-level and run-level auditing.
- Replay-safe ingestion and source immutability protection.
- Independent source-to-target reconciliation.
- Controlled failure and recovery validation.

### Validation Results

| Validation | Result |
|---|---|
| Source files processed | 6 |
| Expected Bronze records | 645 |
| Actual Bronze records | 645 |
| Additional records inserted during replay | 0 |
| File-level audit validation | PASS |
| Run-level audit validation | PASS |
| Recovery acceptance tests | 4/4 PASS |
| Test resource cleanup | PASS |

### Execution Metrics

| Metric | Initial Run | Replay Run |
|---|---:|---:|
| Input records | 645 | 645 |
| Accepted records | 645 | 0 |
| Replay records | 0 | 645 |
| Duration | 104.58s | 34.78s |

### Documentation

[Phase 2 — Bronze Implementation](docs/bronze_implementation.md)

### Engineering Scope

Validated using a controlled synthetic dataset in Databricks Free Edition under a single-writer architecture. Recovery scenarios simulate persisted interruption states. Production-scale performance and concurrent execution remain outside the current acceptance scope.

### Next Phase

Phase 3 — Silver Layer: business data-quality validation, deduplication, CDC ordering, conflict handling, stale event protection, soft deletes and incremental Delta MERGE.


## Phase 3 — Silver Layer

**Status:** Technical Acceptance Completed

### Implementation Highlights

- Explicit Silver business schema contracts.
- Business data-quality validation and referential integrity.
- Deterministic CDC processing using event sequence and timestamp.
- Exact and equivalent event deduplication.
- Historical event identity and ordering conflict detection.
- Stale event protection and soft-delete processing.
- Persistent CDC recovery intent.
- Recovery-safe and idempotent Delta MERGE.
- Immutable canonical event ledger.
- Deterministic rejection and quarantine persistence.
- Version-pinned Delta input snapshots.
- Persistent batch lifecycle and execution auditing.
- Independent source-to-target reconciliation.

### Final Silver Data Reconciliation

| Metric | Expected | Actual | Result |
|---|---:|---:|---|
| Customers | 100 | 100 | PASS |
| Products | 30 | 30 | PASS |
| Total orders | 503 | 503 | PASS |
| Active orders | 500 | 500 | PASS |
| Soft-deleted orders | 3 | 3 | PASS |
| Canonical CDC ledger records | 15 | 15 | PASS |
| Rejected records | 0 | 0 | PASS |
| Recovery intent records | 31 | 31 | PASS |

### CDC Execution Metrics

| Metric | Initial CDC Run | Replay |
|---|---:|---:|
| Input events | 15 | 0 |
| Accepted events | 15 | 0 |
| Rejected events | 0 | 0 |
| Duplicate events | 0 | 0 |
| Stale events | 0 | 0 |
| Verified order changes | 15 | No new processing |
| Inserted ledger records | 15 | No new processing |
| Execution status | COMPLETED | SKIPPED |
| Execution duration | 184.45s | Not recorded |

### Validation Results

| Validation Category | Passed | Total |
|---|---:|---:|
| Automated test scenarios | 205 | 205 |
| Independent Silver acceptance checks | 18 | 18 |
| **Combined validations** | **223** | **223** |

### Failure Recovery Validation

The implementation successfully demonstrated controlled recovery from:

- Failure before durable intent persistence.
- Failure after durable intent persistence.
- Interruption after Silver Delta MERGE.
- Interruption between ledger and rejection commits.
- Failure after audit persistence.
- Interruption after logical batch completion.
- Missing execution audit completion.
- Completed batch replay.

Recovery tests used isolated Delta tables, controlled failure injection and persistent state reconciliation.

### Negative CDC Validation

An isolated integration scenario processed 11 event occurrences:

| Outcome | Count |
|---|---:|
| APPLIED | 2 |
| REJECTED | 6 |
| DUPLICATE | 2 |
| STALE | 1 |
| Total | 11 |

The test produced seven canonical event ledger records and eight rejection records.

Cross-audit recovery persisted all eight missing rejection records without additional Silver order changes or duplicate ledger entries.

### Documentation

Detailed implementation evidence, architecture decisions, operational metrics and known limitations are available in [Phase 3 — Silver Implementation](docs/silver_implementation.md).

### Engineering Scope

The implementation demonstrates production-oriented data engineering practices using Databricks Free Edition, synthetic datasets and a controlled single-writer architecture.

Actual infrastructure termination, concurrent writer coordination, enterprise-scale performance, production service levels and automated deployment remain outside the current validated scope.

The measured CDC execution duration is a baseline observation rather than an optimized performance benchmark.

### Next Phase

Phase 4 — Gold Layer:

- Customer and product dimensions using SCD Type 1.
- Incremental date dimension.
- Order-level fact table.
- Daily and monthly revenue aggregations.
- Product and customer revenue aggregations.
- Consistent Gold publication and recovery.
- Independent analytical reconciliation.

Revenue calculations will use historical order prices and include only nondeleted COMPLETED orders.

### Engineering Principles

**Simplicity first. Correctness always. Optimization based on evidence.**