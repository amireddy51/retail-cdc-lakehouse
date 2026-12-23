# Retail CDC Lakehouse — Business Requirements

**Project:** Retail CDC Lakehouse (POC-3)
**Document version:** 1.0
**Original baseline status:** Proposed — Pending approval
**Technical evidence review:** December 23, 2026 (see Section 14)
**Formal enterprise stakeholder approval:** Not performed (simulated POC)
**Environment:** Databricks Free Edition
**Project type:** Production-oriented engineering POC

## 1. Business Background

A retail organization manages customers, products and orders through transactional source systems.

Order information changes continuously as customers place, modify, complete or cancel orders.

The organization requires a centralized analytics platform that processes these changes reliably and provides accurate business metrics without duplicating transactions or revenue.

## 2. Business Problem

The organization faces the following challenges:

- Data is distributed across multiple source datasets.
- Order records change after their initial creation.
- Duplicate and out-of-order events can produce incorrect results.
- Deleted and cancelled orders can incorrectly contribute to revenue.
- Invalid records can affect downstream reporting.
- Pipeline failures can result in incomplete processing.
- Business users require consistent and trustworthy analytical datasets.

## 3. Business Objectives

| ID | Objective |
|---|---|
| BO01 | Establish a centralized retail analytics platform. |
| BO02 | Process initial and incremental source data reliably. |
| BO03 | Maintain accurate current order information. |
| BO04 | Prevent duplicate transactions and revenue. |
| BO05 | Deliver accurate and consistent business metrics. |
| BO06 | Support traceability, auditing and failure recovery. |
| BO07 | Maintain a scalable and maintainable engineering solution. |

## 4. Business Stakeholders

| Role | Responsibility |
|---|---|
| Business Owner | Defines objectives and approves requirements. |
| Finance Team | Defines revenue calculation rules. |
| Retail Operations | Defines order lifecycle and operational requirements. |
| Data Architect | Defines architecture and technical standards. |
| Data Engineer | Develops and maintains data pipelines. |
| QA Engineer | Validates business and technical behavior. |
| Data Analyst | Consumes curated analytical datasets. |
| Platform Engineer | Supports deployment and operations. |
| Security Administrator | Defines access and governance requirements. |

These stakeholder responsibilities are simulated for this POC.

## 5. Functional Requirements

| ID | Requirement |
|---|---|
| FR01 | Ingest customer, product and order datasets. |
| FR02 | Ingest incremental order CDC events. |
| FR03 | Preserve original source records and ingestion metadata. |
| FR04 | Validate mandatory fields and data types. |
| FR05 | Detect duplicate records and events. |
| FR06 | Process INSERT, UPDATE and DELETE events. |
| FR07 | Apply deterministic CDC event ordering. |
| FR08 | Prevent stale events from overwriting newer records. |
| FR09 | Quarantine invalid and conflicting records. |
| FR10 | Maintain current customer, product and order information. |
| FR11 | Preserve deleted orders using soft-delete semantics. |
| FR12 | Maintain customer, product and date dimensions. |
| FR13 | Maintain an order-level fact table. |
| FR14 | Calculate daily and monthly revenue. |
| FR15 | Calculate customer-level and product-level revenue. |
| FR16 | Reconcile analytical metrics against validated source data. |
| FR17 | Support replay-safe pipeline execution. |
| FR18 | Support recovery after processing failures. |
| FR19 | Record operational execution metrics. |
| FR20 | Provide curated datasets for analytical consumption. |

## 6. Core Business Rules

| ID | Business Rule |
|---|---|
| BR01 | Each order must have a unique order identifier. |
| BR02 | Each CDC event must have a stable event identifier. |
| BR03 | Event sequence is the primary CDC ordering attribute. |
| BR04 | Event timestamp is the secondary ordering attribute. |
| BR05 | Identical event replays must not change the business result. |
| BR06 | Older events must not overwrite newer accepted order state. |
| BR07 | Conflicting events with identical ordering must be quarantined. |
| BR08 | Deleted orders must remain available for historical traceability. |
| BR09 | Only nondeleted COMPLETED orders contribute to revenue. |
| BR10 | Order revenue equals quantity multiplied by historical order unit price for eligible orders. |
| BR11 | Current product prices must not overwrite historical order prices. |
| BR12 | Customer and product references must satisfy referential integrity requirements. |
| BR13 | Financial calculations must use decimal arithmetic. |
| BR14 | Revenue aggregations must reconcile with the order fact table. |
| BR15 | Reprocessing unchanged input must not duplicate business records or revenue. |

Detailed CDC edge cases and source validation rules will be finalized in the data contracts.

## 7. Key Performance Indicators

| KPI | Definition |
|---|---|
| Total Orders | Count of unique orders, including soft-deleted orders. |
| Active Orders | Count of orders that are not soft-deleted. |
| Deleted Orders | Count of soft-deleted orders. |
| Completed Orders | Count of nondeleted orders with COMPLETED status. |
| Total Revenue | Sum of quantity multiplied by historical unit price for eligible orders. |
| Units Sold | Sum of quantities for revenue-eligible orders. |
| Average Order Value | Total revenue divided by revenue-eligible order count. NULL when the count is zero. |
| Daily Revenue | Eligible revenue grouped by order date. |
| Monthly Revenue | Eligible revenue grouped by order month. |
| Product Revenue | Eligible revenue grouped by product. |
| Customer Revenue | Eligible revenue grouped by customer. |

## 8. Nonfunctional Requirements

| ID | Requirement |
|---|---|
| NFR01 | Code must be readable, modular and maintainable. |
| NFR02 | Shared logic must not be unnecessarily duplicated. |
| NFR03 | Processing must use distributed Spark operations where appropriate. |
| NFR04 | Pipeline execution must avoid unnecessary scans and writes. |
| NFR05 | Business processing and comprehensive regression testing must remain separate. |
| NFR06 | Execution performance must be measured and documented. |
| NFR07 | Scalability must be evaluated within available compute limits. |
| NFR08 | Operational state must support repeatable execution and recovery. |
| NFR09 | Credentials and sensitive information must not be committed to Git. |
| NFR10 | Source code, configuration and documentation must be version-controlled. |
| NFR11 | Failures must produce actionable operational information. |
| NFR12 | Each phase must undergo functional, technical and applicable performance acceptance. |

## 9. Project Scope

### In Scope

- Synthetic retail source datasets.
- Initial and incremental batch ingestion.
- Medallion architecture.
- Unity Catalog governance.
- Delta Lake managed tables.
- Order CDC processing.
- Data quality and quarantine.
- Dimensional modeling.
- Revenue analytics.
- Automated testing.
- Pipeline orchestration.
- Failure recovery.
- Performance benchmarking.
- Git-based development.

### Out of Scope for the Core Implementation

- Live enterprise source-system connectivity.
- Real customer personal information.
- Payment gateway integration.
- Inventory forecasting.
- Machine learning models.
- Enterprise high-availability guarantees.
- Multi-region disaster recovery.
- Multiple competing CDC implementations.

Streaming and declarative CDC may be evaluated separately after the core batch pipeline is accepted.

## 10. Business Acceptance Criteria

| ID | Acceptance Criterion |
|---|---|
| AC01 | Initial source datasets are ingested and reconciled successfully. |
| AC02 | Valid CDC events produce the expected order state. |
| AC03 | Duplicate events do not duplicate business records. |
| AC04 | Stale events do not overwrite newer records. |
| AC05 | Invalid and conflicting records are handled according to the data contract. |
| AC06 | Soft-deleted orders do not contribute to revenue. |
| AC07 | Revenue calculations match independently derived expected results. |
| AC08 | Revenue aggregations reconcile with the fact table. |
| AC09 | Reprocessing unchanged input preserves business results. |
| AC10 | Controlled failure and recovery scenarios complete successfully. |
| AC11 | Code passes functional and technical review. |
| AC12 | Performance and scalability results are documented. |

## 11. Assumptions and Constraints

- Source data is synthetic.
- The core pipeline uses batch processing.
- The initial implementation assumes one controlled pipeline writer.
- Databricks Free Edition imposes compute and platform limitations.
- Business date and timestamp semantics will be finalized in the data contract.
- Performance targets will be established using measured execution baselines.
- Enterprise production readiness is not implied by successful POC execution.

## 12. Requirements Change Management

Changes to approved business rules must be documented with their rationale, affected components and required regression tests.

No business rule may be silently changed during implementation.

## 13. Original Approval Status

Business requirements: Pending approval.

Technical architecture: Pending review.

Implementation: Not started.

Runtime validation: Not started.

## 14. Subsequent Acceptance Update — December 23, 2026

The original requirement definitions, business rules, acceptance criteria and scope remain unchanged. The statuses in Section 13 describe the original proposed baseline, not the current implementation.

| Review area | Current status |
|---|---|
| Core POC implementation | Completed |
| Functional POC validation | Supported by recorded validation evidence |
| Operational POC validation | Completed within the documented scope |
| Requirements traceability | Documented |
| Technical architecture and readiness assessment | Documented, with limitations |
| Comprehensive code and security review | Not established; preliminary repository inspection completed |
| Formal enterprise stakeholder sign-off | Not performed; stakeholder roles are simulated |
| Final repository delivery | Pending final GitHub milestone |

The latest unchanged-input operational workflow succeeded on December 23, 2026. The Bronze layer accepted zero new records, Silver CDC recognized that there were no new files, and Gold reused its already-published batch. Publication and lifecycle validation passed 5/5; final business validation passed 8/8.

Current KPI values and detailed evidence are maintained in the [final acceptance report](final_acceptance.md). Requirement-level evidence and statuses are maintained in the [requirements traceability matrix](requirements_traceability.md). The [architecture and production readiness assessment](production_readiness.md) documents the remaining gaps, including the incomplete comprehensive security and code reviews.

Successful POC acceptance does not imply enterprise production readiness or formal approval of every requirement. Qualified and open items remain recorded in the traceability matrix.
