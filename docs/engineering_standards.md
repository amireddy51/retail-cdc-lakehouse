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

Operational logs should be concise, structured and actionable.

Capture relevant information:

- Run ID and batch ID.
- Processing stage.
- Execution status.
- Input and output counts.
- Accepted and rejected records.
- Duplicate and stale events.
- Inserted and updated records.
- Execution duration.
- Error code and error message.

Avoid excessive per-record logging and unnecessary PASS messages.

Do not execute additional expensive Spark actions solely to produce redundant log output.

## 12. Testing Strategy

| Test Category | Purpose |
|---|---|
| Unit | Verify individual business rules and functions. |
| Integration | Verify Spark transformations and Delta operations. |
| Regression | Protect previously accepted functionality. |
| End-to-end | Verify complete source-to-Gold processing. |
| Negative | Verify invalid and conflicting input handling. |
| Idempotency | Verify safe replay behavior. |
| Recovery | Verify restart after controlled failures. |
| Performance | Evaluate execution efficiency and scaling. |
| Security | Verify supported access and governance controls. |

### Test Implementation Rules

- Keep comprehensive tests separate from normal pipeline execution.
- Use deterministic test fixtures.
- Derive expected business results independently of implementation logic.
- Test both successful and failing scenarios.
- Use isolated tables for destructive or failure-injection tests.
- Do not modify accepted business tables during isolated testing.
- Record actual test outcomes.
- Do not report tests as passed unless they were executed successfully.
- Avoid counting repeated assertions as independent scenario coverage.
- Document untested scenarios and environmental limitations.

## 13. Performance Testing Strategy

Establish a baseline during the first applicable processing phase.

Proposed workload progression:

| Workload | Order Volume | Purpose |
|---|---:|---|
| Functional | 500 | Business correctness |
| Small benchmark | 10,000 | Initial performance baseline |
| Medium benchmark | 100,000 | Scaling and transformation analysis |
| Larger benchmark | 1,000,000 | Scalability evaluation, subject to quotas |

Larger datasets must be generated reproducibly using synthetic data.

Benchmark initial processing, incremental processing and exact replay separately.

Include representative CDC volume and key distribution.

Do not assume that increasing the number of orders alone establishes production-scale behavior.

## 14. Performance Measurement

Capture applicable metrics:

| Metric | Purpose |
|---|---|
| End-to-end duration | Overall processing efficiency |
| Stage duration | Identify expensive processing stages |
| MERGE duration | Measure incremental write performance |
| Input and output rows | Measure workload and processing results |
| Files read and written | Evaluate storage efficiency |
| Bytes processed | Evaluate data movement where available |
| Shuffle and spill | Evaluate distributed execution behavior |
| Replay duration | Evaluate repeated-processing overhead |
| Recovery duration | Evaluate operational resilience |

Record the dataset size, input characteristics, runtime environment and benchmark conditions.

Where practical, repeat benchmarks and distinguish startup overhead from processing time.

Compare equivalent workloads when evaluating optimizations.

Do not claim performance improvements without measured evidence.

## 15. Cost Optimization

- Avoid unnecessary job executions.
- Avoid repeated scans of unchanged datasets.
- Avoid unnecessary full-table rewrites.
- Process incremental input where appropriate.
- Avoid premature storage optimizations.
- Review available execution and usage metrics.
- Respect Free Edition compute quotas.

Actual enterprise compute cost savings must not be claimed without appropriate billing evidence.

Execution duration and data movement may be used as efficiency indicators, not direct dollar-cost measurements.

## 16. Git and CI/CD Standards

- GitHub is the source of truth for project code and documentation.
- Review changes before committing.
- Use meaningful commit messages.
- Keep generated files, credentials and unnecessary artifacts out of Git.
- Introduce automated formatting, linting and supported tests.
- Version-control job definitions and deployment configuration.
- Keep deployment-specific settings separate from business logic.
- Verify supported authentication and deployment capabilities.
- Record known limitations.

A successful Git commit does not establish functional or technical acceptance.

## 17. Mandatory Code Review

Before executing new implementation code, review:

1. Alignment with approved requirements.
2. Function and module responsibilities.
3. Duplicate or unnecessary logic.
4. Data types and schema compatibility.
5. Spark transformations and actions.
6. Join and MERGE behavior.
7. Memory and scalability risks.
8. Error handling and recovery.
9. Security and configuration.
10. Testability and readability.

Syntax checks and static reviews do not replace runtime testing.

The reviewer must distinguish inspected source code from assumptions.

## 18. Phase Acceptance Gates

### Gate A — Functional Acceptance

- Approved business requirements implemented.
- Expected business results verified.
- Applicable positive and negative scenarios passed.

### Gate B — Technical Acceptance

- Actual source code reviewed.
- No unjustified duplication.
- Module responsibilities are clear.
- Supported APIs and dependencies verified.
- Error handling and security reviewed.

### Gate C — Performance Acceptance

- Applicable execution metrics recorded.
- Unnecessary scans and actions reviewed.
- Relevant scalability risks identified.
- Optimization decisions supported by evidence.

### Gate D — Operational Acceptance

- Applicable replay behavior verified.
- Recovery scenarios tested where relevant.
- Operational logging and audit information verified.
- Known limitations documented.

### Gate E — Delivery Acceptance

- Documentation updated.
- Git changes reviewed.
- Implementation and trade-offs understood.
- Unresolved issues explicitly recorded.

Every applicable gate must pass before a phase is accepted.

A nonapplicable gate requires a documented explanation.

## 19. Definition of Done

A phase is complete only when:

- Its approved requirements are implemented.
- Source code has been reviewed.
- Required tests have passed.
- Applicable performance results are recorded.
- Critical defects are resolved.
- Remaining limitations are documented.
- Documentation reflects actual implementation.
- Git changes are committed and verified.

Do not declare a phase complete based only on generated code or successful notebook execution.

## 20. Platform Limitations

Databricks Free Edition is the implementation environment.

Production-oriented practices will be demonstrated within its supported capabilities.

Enterprise availability, unrestricted scalability, multi-environment deployment, enterprise security and production SLAs must not be claimed unless independently demonstrated.

Unsupported capabilities must be documented.

## 21. Change Management

Changes to approved architecture, business rules or engineering standards require:

- Documented rationale.
- Impact assessment.
- Updated contracts where applicable.
- Relevant regression tests.
- Review before implementation.

Do not silently expand project scope.

## 22. Approval

Engineering standards: Pending approval.

Testing strategy: Pending approval.

Performance strategy: Pending approval.

Implementation status: Not started.