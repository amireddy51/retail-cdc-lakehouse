# Retail CDC Lakehouse — Data Contracts

**Project:** POC-3 — Retail CDC Lakehouse
**Version:** 1.0
**Status:** Proposed — Pending approval
**Platform:** Databricks Free Edition

## 1. Purpose

This document defines source schemas, target schemas, data types, business keys, validation rules and data quality expectations.

The approved contracts are the reference for implementation and automated testing.

## 2. General Data Standards

| Standard | Definition |
|---|---|
| Naming convention | lowercase snake_case |
| Identifiers | STRING |
| Monetary input values | DECIMAL(18,2) |
| Calculated monetary values | DECIMAL(38,2) |
| Quantities | INT |
| Event sequence | BIGINT |
| Business dates | DATE |
| Operational timestamps | TIMESTAMP |
| Timestamp timezone | UTC |
| Boolean values | true or false |
| Currency | USD |
| Date format | yyyy-MM-dd |
| Timestamp format | ISO 8601 with timezone |
| Text encoding | UTF-8 |
| Source file format | CSV with header |

Business identifiers must be nonblank and must not contain leading or trailing whitespace.

Monetary values must not be represented using floating-point types.

## 3. Source Dataset Inventory

| Dataset | Grain | Business Key |
|---|---|---|
| customers.csv | One record per customer | customer_id |
| products.csv | One record per product | product_id |
| orders.csv | One initial record per order | order_id |
| orders_cdc files | One record per CDC event | event_id |

Initial datasets and CDC files must have distinct, immutable source identities.

## 4. Customer Source Contract

### Schema

| Column | Data Type | Nullable | Rule |
|---|---|---|---|
| customer_id | STRING | No | Unique, nonblank |
| customer_name | STRING | No | Nonblank |
| email | STRING | Yes | Synthetic email only |
| city | STRING | Yes | Optional |
| state | STRING | Yes | Optional |
| created_at | TIMESTAMP | No | Valid UTC timestamp |

### Business Rules

- Customer identifiers must be unique.
- Customer names must not be empty.
- Optional fields may be NULL.
- Email addresses are synthetic and are not required for Gold analytics.
- The initial implementation supports customer snapshot upserts.

## 5. Product Source Contract

### Schema

| Column | Data Type | Nullable | Rule |
|---|---|---|---|
| product_id | STRING | No | Unique, nonblank |
| product_name | STRING | No | Nonblank |
| category | STRING | No | Nonblank |
| unit_price | DECIMAL(18,2) | No | Greater than zero |
| active_flag | BOOLEAN | No | true or false |

### Business Rules

- Product identifiers must be unique.
- Product prices must be positive.
- Inactive products remain available for historical reporting.
- Changes to current product prices must not modify historical order prices.
- The initial implementation supports product snapshot upserts.

## 6. Initial Order Source Contract

### Schema

| Column | Data Type | Nullable | Rule |
|---|---|---|---|
| order_id | STRING | No | Unique, nonblank |
| customer_id | STRING | No | Valid customer reference |
| product_id | STRING | No | Valid product reference |
| order_date | DATE | No | Valid business date |
| quantity | INT | No | Greater than zero |
| unit_price | DECIMAL(18,2) | No | Greater than zero |
| order_status | STRING | No | Approved status |
| source_sequence | BIGINT | No | Nonnegative |
| updated_at | TIMESTAMP | No | Valid UTC timestamp |

### Order Grain

Each order_id represents one order containing one product.

Multi-product orders and separate order-line modeling are outside the initial scope.

### Allowed Order Statuses

| Status | Revenue Eligible |
|---|---|
| PLACED | No |
| SHIPPED | No |
| COMPLETED | Yes, if not deleted |
| CANCELLED | No |

Order lifecycle transition restrictions are not enforced in the initial contract. The latest valid source state determines the current status.

## 7. Order CDC Source Contract

### Schema

| Column | Data Type | Nullable | Rule |
|---|---|---|---|
| event_id | STRING | No | Stable event identity |
| operation | STRING | No | I, U or D |
| event_sequence | BIGINT | No | Nonnegative |
| event_timestamp | TIMESTAMP | No | Valid UTC timestamp |
| order_id | STRING | No | Nonblank |
| customer_id | STRING | Conditional | Required for I and U |
| product_id | STRING | Conditional | Required for I and U |
| order_date | DATE | Conditional | Required for I and U |
| quantity | INT | Conditional | Positive for I and U |
| unit_price | DECIMAL(18,2) | Conditional | Positive for I and U |
| order_status | STRING | Conditional | Approved status for I and U |
| updated_at | TIMESTAMP | Conditional | Required for I and U |

### Operation Semantics

| Operation | Meaning | Required Payload |
|---|---|---|
| I | Insert | Complete order state |
| U | Update | Complete replacement order state |
| D | Delete | Event metadata and order_id |

Partial update payloads are not supported in the core implementation.

Delete events do not replace existing business attributes with NULL.

Event sequence and event timestamp determine CDC ordering. The updated_at field represents the source business record timestamp and does not override CDC ordering.

## 8. Bronze Target Contracts

### Tables

- bronze.customers_raw
- bronze.products_raw
- bronze.orders_raw
- bronze.orders_cdc_raw

Bronze tables retain source columns and ingestion metadata.

### Common Metadata

| Column | Data Type | Purpose |
|---|---|---|
| _source_file | STRING | Immutable source file identifier |
| _ingested_at | TIMESTAMP | Ingestion timestamp |
| _record_hash | STRING | Deterministic source-record fingerprint |

### Ingestion Rules

- Bronze preserves source business values.
- Business-invalid but structurally readable records are retained for downstream validation.
- Structurally malformed files fail ingestion with an actionable error.
- A failed file must not be marked successfully processed.
- Original source files remain available for investigation.
- Replay of an already processed immutable file must not duplicate its records.
- Identical records occurring multiple times within a source file must not be silently collapsed by Bronze ingestion.
- Record hashes support comparison and traceability; they are not assumed to be unique row identifiers.

The ingestion and recovery design must specify how file identity, atomic table writes and replay protection work together.

## 9. Silver Customer Contract

**Table:** silver.customers

**Logical primary key:** customer_id

| Column | Data Type | Nullable |
|---|---|---|
| customer_id | STRING | No |
| customer_name | STRING | No |
| email | STRING | Yes |
| city | STRING | Yes |
| state | STRING | Yes |
| created_at | TIMESTAMP | No |
| _record_hash | STRING | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

Silver maintains one current validated record per customer.

Unchanged records must not receive unnecessary updates.

## 10. Silver Product Contract

**Table:** silver.products

**Logical primary key:** product_id

| Column | Data Type | Nullable |
|---|---|---|
| product_id | STRING | No |
| product_name | STRING | No |
| category | STRING | No |
| unit_price | DECIMAL(18,2) | No |
| active_flag | BOOLEAN | No |
| _record_hash | STRING | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

Silver maintains one current validated record per product.

Products are not physically removed when they become inactive.

## 11. Silver Order Contract

**Table:** silver.orders

**Logical primary key:** order_id

| Column | Data Type | Nullable |
|---|---|---|
| order_id | STRING | No |
| customer_id | STRING | No |
| product_id | STRING | No |
| order_date | DATE | No |
| quantity | INT | No |
| unit_price | DECIMAL(18,2) | No |
| order_status | STRING | No |
| source_updated_at | TIMESTAMP | No |
| is_deleted | BOOLEAN | No |
| last_event_id | STRING | Yes |
| last_event_sequence | BIGINT | No |
| last_event_timestamp | TIMESTAMP | No |
| _record_hash | STRING | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

### Initial Order State

- is_deleted = false
- last_event_id = NULL
- last_event_sequence = source_sequence
- last_event_timestamp = updated_at

### CDC State

- Accepted events advance the stored event ordering.
- Deletes set is_deleted to true.
- Deletes preserve existing business attributes.
- Older events cannot overwrite newer accepted state.
- Exact replays do not change business or audit attributes.

## 12. Gold Customer Dimension

**Table:** gold.dim_customer

**Grain:** One row per customer.

**Logical primary key:** customer_id

**Dimension type:** SCD Type 1

| Column | Data Type | Nullable |
|---|---|---|
| customer_id | STRING | No |
| customer_name | STRING | No |
| city | STRING | Yes |
| state | STRING | Yes |
| customer_since | TIMESTAMP | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

Email is excluded from Gold because it is not required for the approved analytics.

## 13. Gold Product Dimension

**Table:** gold.dim_product

**Grain:** One row per product.

**Logical primary key:** product_id

**Dimension type:** SCD Type 1

| Column | Data Type | Nullable |
|---|---|---|
| product_id | STRING | No |
| product_name | STRING | No |
| category | STRING | No |
| current_unit_price | DECIMAL(18,2) | No |
| active_flag | BOOLEAN | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

## 14. Gold Date Dimension

**Table:** gold.dim_date

**Grain:** One row per calendar date.

**Logical primary key:** date_key

| Column | Data Type | Nullable |
|---|---|---|
| date_key | INT | No |
| full_date | DATE | No |
| year | INT | No |
| quarter | INT | No |
| month | INT | No |
| month_name | STRING | No |
| year_month | STRING | No |
| day_of_month | INT | No |
| day_of_week | INT | No |
| day_name | STRING | No |
| is_weekend | BOOLEAN | No |

### Calendar Rules

- date_key uses YYYYMMDD.
- year_month uses YYYY-MM.
- ISO weekday numbering uses Monday = 1 and Sunday = 7.
- Saturday and Sunday are weekends.
- Calendar years represented by accepted orders are generated in full.
- Existing calendar records remain unchanged.
- Future years are inserted when required.

## 15. Gold Order Fact Contract

**Table:** gold.fact_orders

**Grain:** One row per order.

**Logical primary key:** order_id

| Column | Data Type | Nullable |
|---|---|---|
| order_id | STRING | No |
| customer_id | STRING | No |
| product_id | STRING | No |
| date_key | INT | No |
| order_date | DATE | No |
| quantity | INT | No |
| order_unit_price | DECIMAL(18,2) | No |
| order_status | STRING | No |
| is_deleted | BOOLEAN | No |
| order_amount | DECIMAL(38,2) | No |
| revenue_amount | DECIMAL(38,2) | No |
| units_sold | BIGINT | No |
| _created_at | TIMESTAMP | No |
| _updated_at | TIMESTAMP | No |

### Financial Rules

Order amount = quantity × historical order unit price.

Revenue amount = order amount when the order is COMPLETED and not deleted; otherwise zero.

Units sold = quantity when the order is COMPLETED and not deleted; otherwise zero.

Order amount remains available for cancelled and deleted orders but must not be confused with recognized revenue.

This POC defines recognized revenue using current order status and order date. It does not implement accounting recognition dates, refunds, taxes or financial-period adjustments.

## 16. Gold Revenue Aggregation Contracts

### Tables and Grain

| Table | Logical Key |
|---|---|
| gold.agg_daily_revenue | order_date |
| gold.agg_monthly_revenue | month_start_date |
| gold.agg_product_revenue | product_id |
| gold.agg_customer_revenue | customer_id |

Daily and monthly keys use DATE.

Customer and product keys use STRING.

### Common Measures

| Column | Data Type | Nullable |
|---|---|---|
| total_order_count | BIGINT | No |
| active_order_count | BIGINT | No |
| deleted_order_count | BIGINT | No |
| revenue_order_count | BIGINT | No |
| units_sold | BIGINT | No |
| total_revenue | DECIMAL(38,2) | No |
| average_order_value | DECIMAL(38,2) | Yes |

### Aggregation Rules

- Total order count includes soft-deleted orders.
- Active order count excludes soft-deleted orders.
- Revenue order count includes only nondeleted COMPLETED orders.
- Average order value equals total revenue divided by revenue order count, rounded to two decimal places.
- Average order value is NULL when revenue order count is zero.
- Aggregation groups include groups represented by fact records, even when eligible revenue is zero.
- Groups no longer represented by fact records must not remain as stale analytical results.
- All four aggregation tables must reconcile with the fact table.

## 17. Operational Data Contracts

### Proposed Operational Tables

| Table | Logical Key | Responsibility |
|---|---|---|
| audit.pipeline_runs | run_id | Execution status and metrics |
| audit.processed_files | dataset and source_file | File processing state |
| audit.rejected_records | rejection_id | Rejected records and reasons |
| audit.cdc_event_ledger | event_id | CDC identity and processing outcome |

Detailed operational schemas, status transitions and deterministic identifiers will be finalized in the CDC and recovery design.

## 18. Data Quality Rules

| Rule ID | Validation | Failure Handling |
|---|---|---|
| DQ01 | Required source fields | Quarantine invalid record |
| DQ02 | Structurally malformed source file | Fail file ingestion |
| DQ03 | Invalid business identifier | Quarantine invalid record |
| DQ04 | Duplicate initial business keys | Quarantine ambiguous records |
| DQ05 | Nonpositive quantity | Quarantine invalid record |
| DQ06 | Nonpositive unit price | Quarantine invalid record |
| DQ07 | Invalid order status | Quarantine invalid record |
| DQ08 | Unsupported CDC operation | Quarantine invalid event |
| DQ09 | Invalid CDC ordering attributes | Quarantine invalid event |
| DQ10 | Missing customer or product reference | Quarantine affected order or event |
| DQ11 | Exact duplicate CDC event | Ignore repeated application |
| DQ12 | Conflicting CDC event identity or ordering | Quarantine conflict |
| DQ13 | Stale CDC event | Record stale outcome; do not apply |
| DQ14 | Duplicate target logical key | Fail processing |
| DQ15 | Gold referential integrity violation | Fail publication |
| DQ16 | Revenue reconciliation mismatch | Fail publication |
| DQ17 | Unexpected source schema change | Fail affected ingestion |

## 19. Hashing and Audit Semantics

Record fingerprints must use a documented, deterministic serialization of explicitly ordered fields.

Hash generation must preserve distinctions between NULL, empty strings, decimal values and timestamps.

Volatile ingestion and processing timestamps must not be included in business-content fingerprints.

_created_at represents initial target creation time.

_updated_at changes only when accepted persisted state changes.

Hash-based comparison must not replace mandatory business-key validation.

## 20. Schema Evolution

- Source schemas are explicit.
- Unexpected columns or incompatible type changes require review.
- Automatic schema evolution is disabled for the core implementation unless explicitly approved.
- Approved changes must update the contract, implementation and regression tests.
- Breaking changes require a migration plan.

## 21. Key Enforcement

Logical primary keys and foreign keys define required business relationships.

Their uniqueness and referential integrity must be validated by the pipeline or automated tests as appropriate.

Do not assume that informational Unity Catalog primary-key and foreign-key declarations enforce uniqueness or referential integrity.

Supported NOT NULL and CHECK constraints may be used where they provide meaningful protection.

## 22. Contract Acceptance

Before implementation:

- Source schemas must be approved.
- Target grains and keys must be approved.
- Data types and nullability must be reviewed.
- CDC operation semantics must be approved.
- Financial definitions must be approved.
- Operational contracts must be finalized.
- Test fixtures must be aligned with the contracts.

Contract status: Pending approval.

Implementation status: Not started.