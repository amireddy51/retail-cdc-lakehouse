# Retail CDC Lakehouse — Gold Publication and Recovery Design

**Project:** POC-3 — Retail CDC Lakehouse  
**Version:** 1.0  
**Design item:** DG06  
**Status:** Proposed design — implementation and validation pending

## 1. Objective

Implement consistent, recoverable and replay-safe publication of Gold analytical tables.

Consumers must access a complete, validated analytical release rather than partially updated tables.

## 2. Gold Table Inventory

| Table | Logical Key | Persistence Strategy |
|---|---|---|
| gold.dim_customer | customer_id | SCD Type 1 MERGE |
| gold.dim_product | product_id | SCD Type 1 MERGE |
| gold.dim_date | date_key | Insert-only extension |
| gold.fact_orders | order_id | Change-aware MERGE |
| gold.agg_daily_revenue | order_date | Change-aware reconciliation |
| gold.agg_monthly_revenue | month_start_date | Change-aware reconciliation |
| gold.agg_product_revenue | product_id | Change-aware reconciliation |
| gold.agg_customer_revenue | customer_id | Change-aware reconciliation |

Existing Gold business contracts remain unchanged.

## 3. Processing Architecture

```text
Validated Silver Tables
          |
          v
Capture Fixed Source Delta Versions
          |
          v
Persist Publication Intent
          |
          v
Build and Persist Dimensions
          |
          v
Build and Persist Order Fact
          |
          v
Recompute and Reconcile Aggregations
          |
          v
Validate All Eight Gold Tables
          |
          v
Publish Validated Delta Versions
          |
          v
Consistent Analytical Consumption
```

Reusable processing logic resides under src/.

Notebooks serve as focused execution entry points.

Automated regression tests remain separate from routine pipeline execution.

## 4. Publication Metadata Contract

**Table:** audit.gold_publications

**Grain:** One record per logical Gold publication batch.

**Logical primary key:** batch_id

| Column | Data Type | Nullable |
|---|---|---|
| batch_id | STRING | No |
| model_version | STRING | No |
| source_versions | MAP<STRING,BIGINT> | No |
| starting_gold_versions | MAP<STRING,BIGINT> | No |
| published_versions | MAP<STRING,BIGINT> | Yes |
| status | STRING | No |
| prepared_at | TIMESTAMP | No |
| published_at | TIMESTAMP | Yes |
| updated_at | TIMESTAMP | No |

Version maps use fully qualified table names.

source_versions contains the three Silver input table versions.

starting_gold_versions contains all eight Gold table versions captured before processing.

published_versions contains the eight validated Gold output versions. It is populated during the VALIDATED transition and becomes available for consumption only after the PUBLISHED transition.

Existing audit.pipeline_runs records individual execution attempts using stage GOLD.

No separate execution audit table is required.

## 5. Logical Batch Identity

The logical Gold batch identifier is a deterministic SHA-256 fingerprint derived from:

- Canonically ordered Silver table identifiers and Delta versions.
- Explicit Gold model version.

The same input versions and model version produce the same logical batch identifier.

Individual execution attempts receive independent run identifiers.

A model version must change when business logic or analytical contracts change in a manner requiring recomputation.

Previously published input identities must not create duplicate analytical effects.

## 6. Publication Lifecycle

| Status | Meaning |
|---|---|
| PREPARED | Durable input and starting-state references registered |
| BUILDING | Gold processing in progress |
| VALIDATED | All eight output versions captured and reconciled |
| PUBLISHED | Complete analytical release available |
| FAILED | Recovery or investigation required |

Normal lifecycle:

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

Incomplete processing may transition to FAILED.

Recovery resumes from persisted metadata and verified table state.

Published records are immutable.

An incomplete publication must be recovered before starting a newer publication.

## 7. Source Snapshot Consistency

Gold processing requires completed Silver processing.

The pipeline must:

- Confirm that required Silver processing has completed.
- Block execution when unresolved Silver CDC processing exists.
- Capture all three Silver input versions before Gold processing.
- Persist the captured versions before modifying Gold tables.
- Read the captured versions throughout the logical batch.
- Prevent overlapping upstream writes during snapshot capture.

Example:

```sql
SELECT *
FROM retail_poc3.silver.orders VERSION AS OF 5;
```

The version number above is illustrative.

A set of individually captured Delta versions is not automatically a globally atomic snapshot. The controlled single-writer execution model is required to establish a coherent input boundary.

## 8. Dimension Processing

Customer and product dimensions use SCD Type 1.

Processing must:

- Validate logical-key uniqueness.
- Insert valid new records.
- Update only changed business attributes.
- Preserve original creation timestamps.
- Avoid modifying unchanged records.
- Exclude unnecessary personal information.

The date dimension generates complete calendar years represented by accepted orders.

Existing calendar records remain unchanged. Missing calendar records are inserted when required.

Unexpected missing customer or product keys must fail validation rather than cause unapproved physical deletion.

## 9. Order Fact Processing

The fact table maintains one record per order, including soft-deleted orders.

The following business rules apply:

```text
order_amount = quantity × historical order unit price

revenue_amount =
    order_amount when COMPLETED and not deleted
    otherwise zero

units_sold =
    quantity when COMPLETED and not deleted
    otherwise zero
```

Financial measures use DECIMAL(38,2).

Current product prices must not replace historical order prices.

Existing fact records are updated only when persisted analytical attributes change.

Unexpected disappearance of previously accepted orders must block publication.

## 10. Revenue Aggregation Strategy

Initial implementation uses full distributed recomputation from the intended fact state.

All four aggregation tables maintain:

- total_order_count
- active_order_count
- deleted_order_count
- revenue_order_count
- units_sold
- total_revenue
- average_order_value

Average order value is rounded to two decimal places and remains NULL when revenue_order_count is zero.

Aggregation persistence must:

- Insert new analytical groups.
- Update changed measures.
- Preserve unchanged groups.
- Remove groups no longer represented by fact records.

Unconditional table replacement is not required.

Incremental aggregation optimization will be considered only when supported by correctness and performance evidence.

## 11. Recovery Semantics

The publication metadata provides durable references to:

- Fixed Silver input versions.
- Starting Gold table versions.
- Gold model version.
- Fixed batch preparation timestamp.
- Validated output versions.

Recovery reconstructs intended Gold states using the same input snapshots, starting Gold snapshots and model version.

The original prepared_at timestamp is reused for deterministic creation and modification timestamps.

Before persistence, recovery compares current target records against expected starting and intended final states.

| Actual State | Recovery Action |
|---|---|
| Matches starting state | Apply intended change |
| Matches intended final state | Skip existing change |
| Unexpected state | Block recovery and investigate |

The same recovery principles apply to aggregation groups that require removal.

Recovery must not blindly overwrite unexpected target changes.

## 12. Financial and Data Quality Gates

Before publication, validate the exact candidate output versions.

Required controls:

