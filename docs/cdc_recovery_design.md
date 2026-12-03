# Retail CDC Lakehouse — CDC and Recovery Design

**Project:** POC-3 — Retail CDC Lakehouse
**Version:** 1.0
**Status:** Proposed — Pending approval

## 1. Objective

Implement deterministic, replay-safe batch CDC processing with reliable failure recovery and minimal unnecessary engineering complexity.

The design must preserve business correctness while remaining readable, testable and maintainable.

## 2. Processing Assumptions

- Source files are immutable after delivery.
- CDC events contain stable event identifiers.
- INSERT and UPDATE events contain complete order state.
- DELETE events require order identity and ordering metadata.
- Event sequence and timestamp determine source ordering.
- Initial processing uses one controlled pipeline writer.
- Processing does not depend on notebook-session variables.
- Source events are not assumed to arrive in chronological order.

## 3. CDC Ordering

Compare events using the following attributes in order:

1. event_sequence
2. event_timestamp

An event with a greater sequence is newer regardless of timestamp.

When sequences are equal, the greater event timestamp determines the newer event.

Events with identical ordering and different semantic content are conflicts.

Event identifiers and ingestion timestamps must not be used to arbitrarily resolve conflicting business events.

Initial order state uses source_sequence and updated_at as its ordering baseline.

## 4. Event Identity and Deduplication

The event_id identifies a logical source event.

A deterministic fingerprint represents its semantic content.

The fingerprint includes operation, order identity, ordering attributes and applicable business payload.

Delete fingerprints exclude unused business payload fields.

Rules:

- Same event_id and same semantic content: exact replay.
- Same event_id and different semantic content: identity conflict.
- Different event identifiers with identical ordering and semantic content: equivalent event; do not apply twice.
- Identical ordering with different semantic content: ordering conflict.

Conflicting events discovered before application must not be arbitrarily selected as winners.

Conflicts discovered after an earlier event has been applied must be quarantined and reported. Previously accepted state is not automatically reversed.

## 5. CDC Decision Matrix

| Condition | Outcome |
|---|---|
| Valid INSERT for unknown order | APPLIED |
| New INSERT for existing order | REJECTED |
| Newer UPDATE for active order | APPLIED |
| UPDATE for unknown order | REJECTED |
| Newer DELETE for active order | APPLIED |
| DELETE for unknown order | REJECTED |
| Exact event replay | DUPLICATE |
| Equivalent event at same ordering | DUPLICATE |
| Older event | STALE |
| Conflicting event identity | REJECTED |
| Conflicting event ordering | REJECTED |
| UPDATE after soft deletion | REJECTED |
| Reinsertion after soft deletion | REJECTED |
| Newer DELETE for already deleted order | APPLIED; advance ordering metadata |
| Invalid or incomplete payload | REJECTED |
| Invalid reference | REJECTED |
| Newer UPDATE with unchanged business attributes | APPLIED; advance ordering metadata |

Previously recorded terminal event outcomes must not be overwritten merely because the input is replayed.

Duplicate observations may be recorded as run-level metrics without creating duplicate ledger entries.

## 6. Event Processing Strategy

Processing stages:

1. Read unprocessed or recoverable Bronze input.
2. Validate required event attributes and payload.
3. Identify duplicate and conflicting events.
4. Compare against persisted event identities.
5. Evaluate valid events in deterministic order per order_id.
6. Derive the final accepted state per affected order.
7. Persist recoverable processing intent.
8. Apply the final order state through Delta MERGE.
9. Persist rejected records and terminal event outcomes.
10. Reconcile processing results and complete the run.

The MERGE source must contain no more than one final state per order_id.

Intermediate events must be evaluated when their validity depends on previous events in the same batch.

Implementation must prefer distributed Spark operations. Unbounded driver-side collection and per-record Spark actions are prohibited.

## 7. Soft-Delete Semantics

DELETE events do not physically remove Silver orders.

An accepted DELETE:

- Sets is_deleted to true.
- Preserves existing business attributes.
- Advances last_event_id.
- Advances last_event_sequence.
- Advances last_event_timestamp.
- Updates the operational modification timestamp.

Deleted orders remain available for historical analysis but contribute zero revenue and zero units sold.

Reactivation is outside the approved core scope.

## 8. Delta MERGE Requirements

The logical match key is order_id.

Before MERGE:

- Validate source-key uniqueness.
- Validate target-key uniqueness through appropriate controls.
- Confirm accepted state transitions.
- Exclude rejected and stale events.

During MERGE:

- Insert valid new order states.
- Update only when accepted persisted state changes.
- Prevent older states from overwriting newer states.
- Preserve the original creation timestamp.
- Avoid physical deletion.

An exact replay must not modify existing business values or audit timestamps.

A no-op business replay does not necessarily imply that Delta transaction history remains unchanged.

## 9. Bronze File Replay Protection

Use the combination of dataset and immutable source-file identity to identify delivered files.

Bronze ingestion must preserve duplicate row occurrences within a source file.

Do not use record hash alone as a unique ingestion key.

Each file's Bronze data must be committed atomically to its destination Delta table.

The proposed implementation uses a file-scoped atomic replacement or an equivalent supported idempotent write mechanism.

Before retrying a file:

- Verify that the source identity and content are unchanged.
- Inspect existing processing state.
- Determine whether the Bronze write already succeeded.
- Reconcile or safely repeat the file-scoped operation.

A file must not be marked successful before its Bronze data is committed.

Changed content under an existing immutable file identity must fail validation.

The exact Delta write API will be verified in Databricks Free Edition before implementation.

## 10. Operational Contracts

### audit.pipeline_runs

Logical key: run_id

| Column | Type |
|---|---|
| run_id | STRING |
| batch_id | STRING |
| stage | STRING |
| status | STRING |
| started_at | TIMESTAMP |
| completed_at | TIMESTAMP |
| input_count | BIGINT |
| accepted_count | BIGINT |
| rejected_count | BIGINT |
| duplicate_count | BIGINT |
| stale_count | BIGINT |
| duration_seconds | DOUBLE |
| error_code | STRING |
| error_message | STRING |

Run identifiers identify individual execution attempts.

Batch identifiers identify the logical input being processed.

### audit.processed_files

Logical key: dataset, source_file

| Column | Type |
|---|---|
| dataset | STRING |
| source_file | STRING |
| content_hash | STRING |
| status | STRING |
| row_count | BIGINT |
| run_id | STRING |
| processed_at | TIMESTAMP |

### audit.cdc_event_ledger

Logical key: event_id

| Column | Type |
|---|---|
| event_id | STRING |
| order_id | STRING |
| event_sequence | BIGINT |
| event_timestamp | TIMESTAMP |
| operation | STRING |
| event_hash | STRING |
| batch_id | STRING |
| status | STRING |
| reason_code | STRING |
| processed_at | TIMESTAMP |

The ledger stores the canonical event identity and processing outcome.

Conflicting observations of an existing event identity are recorded in rejected_records without overwriting the canonical event.

### audit.rejected_records

Logical key: rejection_id

| Column | Type |
|---|---|
| rejection_id | STRING |
| dataset | STRING |
| source_file | STRING |
| record_key | STRING |
| event_id | STRING |
| reason_code | STRING |
| record_payload | STRING |
| batch_id | STRING |
| rejected_at | TIMESTAMP |

Rejection identifiers must be deterministic for the same rejected record and reason.

Payload logging must be limited to approved synthetic data.

Required fields, nullable fields and supported constraints must be finalized before creating the audit tables.

## 11. Persistent Recovery Intent

A logical CDC batch must have a stable identity derived from its immutable inputs.

Before changing Silver order state, persist enough information to reproduce the accepted final states and event outcomes.

Recovery intent must include:

- Batch identity.
- Input references.
- Relevant starting-state references.
- Accepted final order states or sufficient deterministic reconstruction information.
- Planned event outcomes.
- Processing status.

The implementation should use the smallest durable representation that satisfies recovery requirements.

A separate recovery staging table may be introduced if required. Its necessity and schema must be approved before implementation.

A status flag alone is not sufficient recovery information.

## 12. Processing Lifecycle

Proposed batch states:

- PREPARED: Durable processing intent exists.
- APPLYING: Business-state application is in progress.
- APPLIED: Business-state writes have been verified.
- COMPLETED: Event outcomes and reconciliation are complete.
- FAILED: Processing requires recovery or investigation.

Recovery must inspect actual committed state rather than trusting status values alone.

An incomplete batch must be recovered before a newer batch modifies the same order state.

## 13. Failure and Recovery Scenarios

| Failure Point | Recovery Action |
|---|---|
| Before Bronze write | Retry ingestion |
| After Bronze write but before file audit | Verify committed file data and repair audit state |
| Before CDC intent persistence | Rebuild processing plan |
| After intent persistence but before Silver MERGE | Resume the prepared batch |
| After Silver MERGE but before ledger completion | Verify intended final state and complete missing outcomes |
| During quarantine persistence | Replay deterministic rejection writes |
| During Gold processing | Rebuild or resume affected outputs |
| After validation but before publication | Verify output versions and complete publication |
| After publication but before run-status update | Recognize existing publication and repair status |

No recovery operation may blindly repeat a business-state update.

## 14. Gold Publication Strategy

Gold contains multiple Delta tables.

Individual Delta table transactions do not automatically