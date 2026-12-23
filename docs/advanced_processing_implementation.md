# Phase 6 — Advanced Processing and Optimization

## 1. Overview

Phase 6 extends the Retail CDC Lakehouse proof of concept
with advanced ingestion, streaming recovery, Spark execution
analysis and Delta Lake performance engineering.

The objective is to evaluate production-oriented engineering
techniques without introducing unnecessary changes to the
existing operational pipeline.

Environment: Databricks Free Edition
Catalog: retail_poc3
Execution environment: dev
Validation completed: December 23, 2026

## 2. Implementation Scope

- Auto Loader incremental file ingestion
- Structured Streaming with AvailableNow
- Persistent checkpoint management
- File-level replay protection
- Controlled streaming failure injection
- Transactional recovery validation
- Deterministic synthetic dataset generation
- Spark physical execution plan analysis
- Broadcast and sort-merge join comparison
- Delta Lake file compaction
- Data skipping and query profile analysis
- Before-and-after performance benchmarking
- Operational regression validation

## 3. Notebook Inventory

| Notebook | Responsibility |
|---|---|
| 21_validate_performance_baseline | Operational physical layout and execution baseline |
| 22_setup_advanced_processing | Isolated resources and source preparation |
| 23_validate_autoloader | Streaming ingestion, replay and recovery |
| 24_prepare_performance_dataset | Synthetic datasets and distribution assessment |
| 25_validate_spark_execution | Spark execution plans and join comparison |
| 26_validate_delta_optimization | Compaction, benchmarking and query profiling |

## 4. Resource Isolation

All advanced processing experiments were performed in
a dedicated Unity Catalog schema.

Schema:

    retail_poc3.phase6_lab

Managed volume:

    retail_poc3.phase6_lab.streaming_files

Streaming source:

    /Volumes/retail_poc3/phase6_lab/streaming_files/source

Streaming checkpoint:

    /Volumes/retail_poc3/phase6_lab/streaming_files/state/checkpoint

Streaming schema location:

    /Volumes/retail_poc3/phase6_lab/streaming_files/state/schema

Managed Delta tables:

- orders_cdc_stream_raw
- perf_orders_10k
- perf_orders_100k
- perf_products

The existing operational Bronze, Silver and Gold ingestion
logic was not replaced or modified by these experiments.

## 5. Auto Loader and Structured Streaming

### Architecture

    Unity Catalog Volume
            |
            v
    Auto Loader (cloudFiles)
            |
            v
    Structured Streaming (AvailableNow)
            |
            +---- Persistent Checkpoint
            |
            v
    Managed Delta Table

### Engineering Decisions

- Explicit raw CDC schema
- Strict handling of newly introduced source columns
- Immutable input files
- Persistent checkpoint and schema locations
- Source file metadata retained for traceability
- Native Delta streaming sink
- Append-mode ingestion
- Bounded execution using AvailableNow
- Source-to-target multiset reconciliation

### Validation Results

| Scenario | Expected | Observed | Status |
|---|---:|---:|---|
| Initial ingestion | 5 | 5 | PASS |
| Replay new records | 0 | 0 | PASS |
| Incremental ingestion | 5 | 5 | PASS |
| Partial records committed during failure | 0 | 0 | PASS |
| Recovered records | 5 | 5 | PASS |
| Final target records | 15 | 15 | PASS |

Observed replay duration: 4.16 seconds.
Observed incremental ingestion duration: 6.79 seconds.
Observed recovery duration: 5.06 seconds.

File-level replay protection is distinct from business-level
CDC deduplication. Duplicate event identities in newly
arriving files still require downstream validation.

## 6. Controlled Failure and Recovery

A temporary Delta CHECK constraint was introduced on the
isolated streaming target to reject the third CDC file.

Expected error:

    DELTA_VIOLATE_CONSTRAINT_WITH_VALUES

Before the failed execution, the target contained 10 records.
After the failure, the target continued to contain 10 records,
with complete record integrity preserved.

The temporary constraint was removed and the streaming
query restarted using its original checkpoint.

All five previously uncommitted records were recovered.

Final target inventory:

| Source file | Records |
|---|---:|
| orders_cdc_001.csv | 5 |
| orders_cdc_002.csv | 5 |
| orders_cdc_003.csv | 5 |
| Total | 15 |

This experiment validates transaction atomicity and
checkpoint-based recovery for the specific sink-write
failure tested.

Status: PASS

## 7. Operational Performance Baseline

The initial operational assessment examined 15 business
Delta tables across Bronze, Silver and Gold.

The tables contained 25 active data files at the time of
assessment, with an approximate total active file size
of 150.99 KiB.

The operational datasets were too small to justify
additional physical optimization.

The baseline revenue query demonstrated:

- Photon execution
- Column pruning
- Scan-level filtering
- Automatic broadcast hash join selection
- Partial and final aggregation
- Adaptive Query Execution

Observed revenue: 42654.91
Observed revenue orders: 137

## 8. Synthetic Dataset Generation

Deterministic synthetic datasets were generated using
Spark range and hash-based value distribution.

| Metric | 10K dataset | 100K dataset |
|---|---:|---:|
| Record count | 10,000 | 100,000 |
| Unique orders | 10,000 | 100,000 |
| Invalid records | 0 | 0 |
| Physical files | 8 | 8 |
| Active data size (KiB) | 82.85 | 559.26 |
| Average file size (KiB) | 10.36 | 69.91 |
| Product max-to-average ratio | 1.10 | 1.03 |
| Date max-to-average ratio | 1.64 | 1.17 |

A separate synthetic product dimension contains 30
unique product identifiers.

The datasets use deterministic identifiers, decimal
monetary values, bounded quantities and controlled
business status distributions.

No significant product-key imbalance was observed.
Runtime shuffle skew was not independently established.

## 9. Spark Join Strategy Evaluation

The same business query was executed against both
synthetic order datasets.

The automatic physical plans selected
PhotonBroadcastHashJoin.

| Dataset | Revenue orders | Revenue | Observed duration |
|---|---:|---:|---:|
| 10K | 3,317 | 4534759.07 | 0.71s |
| 100K | 32,961 | 45328530.99 | 0.73s |

An additional comparison used three interleaved
executions per strategy against the 100K dataset.

| Strategy | Initial physical join | Median duration |
|---|---|---:|
| Automatic | PhotonBroadcastHashJoin | 0.723s |
| Broadcast hint | PhotonBroadcastHashJoin | 0.686s |
| Merge hint | SortMergeJoin | 0.747s |

All strategies produced identical category-level
business results.

The merge hint introduced additional join redistribution,
sorting and partial Photon fallback in the displayed plan.

Decision:

Retain automatic optimizer join selection. The observed
broadcast hint improvement does not justify hardcoding
join strategies into the operational pipeline.

The inspected explain plans were initial adaptive plans,
not independently captured final executed plans.

## 10. Delta Lake Physical Optimization

Manual OPTIMIZE was executed only against the isolated
100K performance table.

| Metric | Before | After |
|---|---:|---:|
| Delta version | 0 | 1 |
| Active files | 8 | 1 |
| Active data size (KiB) | 559.26 | 604.76 |
| Average file size (KiB) | 69.91 | 604.76 |
| Record count | 100,000 | 100,000 |

File count reduction: 87.50%
Active data size increase: approximately 8.14%
Optimization duration: 4.00 seconds

Validation:

- Schema preservation: PASS
- Complete record reconciliation: PASS
- Physical compaction: APPLIED

File compaction reduced file count but did not reduce
active data size.

## 11. Before-and-After Benchmarking

The same queries were executed against pinned Delta
versions, with three measurements for each workload.

| Workload | Before median | After median | Observed improvement |
|---|---:|---:|---:|
| Full scope | 0.570s | 0.467s | 17.96% |
| Date filter | 0.552s | 0.475s | 13.94% |
| Order ID range | 0.483s | 0.474s | 1.89% |

Business result parity: 3/3 PASS

The measurements indicate potential benefits for broader
queries. The selective order-ID workload showed minimal
observed improvement.

These measurements are exploratory and do not establish
production-scale performance guarantees or cost savings.

## 12. Data Skipping and Query Profiles

The selective order-ID query against Delta version 0
demonstrated effective file pruning.

| Metric | Version 0 | Version 1 |
|---|---:|---:|
| Available files | 8 | 1 |
| Reported files read | 1 | 1 |
| Reported files pruned | 7 | 0 |
| File pruning | 87.50% | 0% |
| Reported file size selected | 69.90 KB | 604.76 KB |
| Rows scanned | 12,500 | Incomplete telemetry |

The original query returned 106 qualifying revenue orders
with total revenue of 129097.50.

The original scan was served from cache.

The post-compaction query profile contained a serverless
executor availability failure followed by a successful
stage retry.

Error:

    AETHER_NO_RESOURCES_AVAILABLE

The exported post-compaction profile did not provide
reliable runtime row-scan, byte-read or cache metrics.

Therefore, the physical file selection evidence is
reported separately from actual runtime I/O measurements.

No unsupported conclusions regarding data skipping
improvements were made.

## 13. Production Optimization Decisions

| Technique | Decision |
|---|---|
| Automatic join strategy | Retain |
| Explicit join hints | Not justified |
| Partitioning | Not required at current scale |
| Liquid clustering | No demonstrated requirement |
| Z-ordering | Not applied |
| Manual shuffle tuning | Not justified |
| File compaction | Evaluate using actual workload evidence |
| VACUUM | Not executed during this experiment |

Physical optimization must be driven by observed
workload characteristics, not applied indiscriminately.

## 14. Operational Regression Validation

The existing bundle-managed Databricks workflow was
executed after completing the advanced processing tests.

Job: retail_cdc_lakehouse_dev
Run ID: 129495197722514
Execution date: December 23, 2026
Duration: 2 minutes 49 seconds

All six workflow tasks succeeded.

| Validation | Observed result |
|---|---|
| Preflight | PASS |
| Source discovery | 7 files |
| Bronze input records | 646 |
| Bronze accepted records | 0 |
| Bronze replay records | 646 |
| Silver initial | Previously completed — SKIPPED |
| Silver CDC | NO_NEW_CDC_FILES |
| Gold publication | BATCH_ALREADY_PUBLISHED |
| Publication lifecycle validation | 5/5 PASS |
| Final workflow validation | 8/8 PASS |

The existing Gold publication remained unchanged.

Gold batch ID:

    e71ece89217ab9975d8e9e302677879837ed5a17ec0c10cacaee60eee5bb627b

### Final Business Metrics

| Metric | Observed |
|---|---:|
| Total orders | 503 |
| Unique orders | 503 |
| Active orders | 500 |
| Deleted orders | 3 |
| Revenue orders | 137 |
| Total order amount | 154651.53 |
| Total revenue | 42654.91 |
| Units sold | 453 |

No business data regression was observed.

## 15. Limitations

- Databricks Free Edition serverless compute was used.
- Synthetic datasets are relatively small.
- Cache and infrastructure variability were not fully controlled.
- Benchmark durations are exploratory observations.
- Post-compaction runtime scan telemetry was incomplete.
- Streaming recovery covers one controlled sink-write failure.
- Streaming validation cells are sequential, state-dependent
  test scenarios, not a production deployment workflow.
- Experimental Delta snapshots remain subject to retention.
- No enterprise-scale cost or throughput guarantees
  are claimed.

## 16. Conclusion

Phase 6 successfully demonstrated advanced ingestion,
checkpoint-based recovery, Spark execution analysis,
physical Delta optimization and evidence-based performance
engineering within an isolated environment.

The operational lakehouse continued to execute successfully
with replay protection and unchanged business metrics.

Phase 6 implementation and validation status: PASS

Next phase: Final Acceptance and Architecture Review.