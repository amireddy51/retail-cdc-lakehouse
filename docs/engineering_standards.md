# Retail CDC Lakehouse — Engineering Standards

**Project:** POC-3 — Retail CDC Lakehouse
**Version:** 1.0
**Status:** Proposed — Pending approval
**Platform:** Databricks Free Edition

## 1. Engineering Objective

Deliver a functionally correct, maintainable, reliable, secure and performance-conscious data engineering solution.

Implementation complexity must be proportional to business requirements.

Successful execution alone does not establish production readiness.

## 2. Core Engineering Principles

| Principle | Mandatory Practice |
|---|---|
| KISS | Choose the simplest solution that satisfies the requirements. |
| DRY | Avoid unnecessary duplication of code and business logic. |
| YAGNI | Do not implement features without justified requirements. |
| Separation of concerns | Separate processing, configuration, testing and orchestration. |
| Modularity | Organize related logic into reusable, testable functions. |
| Fail fast | Detect critical errors before unsafe downstream processing. |
| Idempotency | Repeated processing must preserve correct business results. |
| Observability | Provide meaningful operational metrics and actionable errors. |
| Evidence-based optimization | Measure performance before introducing tuning. |
| Security by design | Protect data, credentials and access from the beginning. |

## 3. Code Organization Standards

- Notebooks act as focused execution entry points.
- Reusable business logic belongs in Python modules.
- Configuration is maintained separately from processing logic.
- Automated tests are maintained independently.
- Each function has a clear responsibility.
- Shared utilities are introduced only when justified.
- Avoid circular dependencies and unnecessary abstraction.
- Do not copy previous notebook implementations into new cells.
- Do not depend on variables created by another notebook session.
- Use descriptive names, appropriate type hints and concise documentation.

Code length is a review indicator, not an artificial acceptance target.

Large functions and notebooks must be reviewed for excessive responsibilities, duplication and unnecessary complexity.

## 4. Python Engineering Standards

- Follow PEP 8 naming and formatting conventions.
- Use explicit imports.
- Avoid wildcard imports.
- Avoid unnecessary global mutable state.
- Use specific exception handling.
- Preserve meaningful error information.
- Never silently suppress processing failures.
- Avoid unnecessary object-oriented abstractions.
- Use standard libraries and supported dependencies where practical.
- Document dependency requirements.
- Use automated formatting and linting where supported.

## 5. PySpark Engineering Standards

| ID | Standard |
|---|---|
| SP01 | Prefer native Spark DataFrame and SQL functions. |
| SP02 | Avoid Python UDFs when native functions satisfy the requirement. |
| SP03 | Avoid unbounded collect(), toPandas() and driver-side processing. |
| SP04 | Do not execute Spark jobs inside per-record loops. |
| SP05 | Avoid repeated count() operations on unchanged datasets. |
| SP06 | Combine compatible data quality metrics into shared aggregations. |
| SP07 | Read only required columns and relevant records. |
| SP08 | Validate join keys and expected join cardinality. |
| SP09 | Avoid unnecessary sorting, shuffling and repartitioning. |
| SP10 | Use broadcast joins only when justified by data size and execution evidence. |
| SP11 | Inspect execution plans for important transformations. |
| SP12 | Evaluate data skew and shuffle behavior where metrics are available. |
| SP13 | Use explicit source schemas. |
| SP14 | Avoid floating-point arithmetic for financial calculations. |
| SP15 | Use only APIs supported by the available Databricks environment. |

Caching, repartitioning and other tuning techniques must not be introduced automatically.

Their use requires platform compatibility and a demonstrated benefit.

## 6. Delta Lake Engineering Standards

- Use managed Delta tables for the core pipeline.
- Validate MERGE source-key uniqueness.
- Use explicit update and insert mappings where appropriate.
- Update records only when accepted state changes.
- Preserve immutable business and audit attributes.
- Prevent stale events from overwriting newer records.
- Avoid unnecessary table rewrites.
- Avoid unconditional overwrite of business-state tables.
- Use file-scoped replacement only where explicitly approved.
- Avoid premature partitioning or clustering of small tables.
- Inspect Delta transaction history and operation metrics.
- Do not assume that multiple Delta table writes form one atomic transaction.
- Do not manually remove transaction logs or data files.
- Define retention requirements before implementing version-dependent recovery.

## 7. Data Quality Standards

Data quality checks must protect actual business requirements.

Required validation categories:

- Schema and structural validity.
- Mandatory field completeness.
- Business-key uniqueness.
- Domain and range validity.
- Referential integrity.
- CDC ordering and event identity.
- Financial reconciliation.

Failure handling:

- Critical structural failures stop the affected processing.
- Invalid business records are quarantined according to the contract.
- Rejected records include actionable reason codes.
- Critical Gold reconciliation failures prevent publication.

Comprehensive historical regression checks must not be repeated inside every processing task.

Runtime checks must remain sufficient to prevent incorrect business results.

## 8. Configuration Management

Centralize environment-specific configuration.

Configuration includes:

- Catalog and schema names.
- Source volume paths.
- Table identifiers.
- Environment designation.
- Supported processing parameters.

Business rules must have one authoritative implementation.

Configuration values must be validated before use.

Secrets must never be stored in configuration files committed to Git.

## 9. Reliability and Recovery Standards

- Use stable logical batch identities.
- Distinguish execution attempts from logical batches.
- Persist sufficient recovery information before dependent writes.
- Recover incomplete processing before conflicting new processing.
- Verify committed state during recovery.
- Prevent duplicate business effects.
- Preserve traceable event outcomes.
- Use deterministic rejection identities.
- Avoid blind retries of non-idempotent operations.
- Document recovery procedures.
- Test controlled failures independently.

The core implementation assumes one controlled writer.

Concurrent-writer safety must not be claimed without implementation and testing.

## 10. Security and Governance Standards

- Use synthetic source data.
- Use Unity Catalog managed assets.
- Apply least-privilege access where supported.
- Do not commit tokens, passwords or credentials.
- Exclude unnecessary personal information from Gold.
- Sanitize operational error messages.
- Restrict access to rejected-record payloads where supported.
- Maintain clear ownership and naming conventions.
- Validate available governance and lineage capabilities.
- Document enterprise security features that cannot be demonstrated.

## 11. Logging and Observability

Operational logs should be