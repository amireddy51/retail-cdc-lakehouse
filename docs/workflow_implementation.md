# Workflow Orchestration and Deployment

## 1. Objective

Orchestrate the retail CDC lakehouse through a parameterized,
dependency-driven Databricks workflow with persistent execution
auditing, recovery protection and business reconciliation.

## 2. Workflow Architecture

The workflow executes six sequential notebook tasks:

| Task | Notebook |
|---|---|
| preflight | 19_workflow_preflight |
| bronze_ingestion | 06_ingest_bronze |
| silver_initial | 12_ingest_silver_initial |
| silver_cdc | 14_ingest_silver_cdc |
| gold_publish | 18_run_gold_pipeline |
| final_validation | 20_workflow_validation |

Downstream tasks require successful upstream execution.

## 3. Execution Controls

- Environment-specific configuration.
- Maximum concurrent job runs: 1.
- Queued workflow execution.
- Serverless compute.
- Native job failure email notifications.
- Dynamic propagation of the Gold publication batch ID.
- Infrastructure readiness validation.
- Final publication and financial reconciliation.

The pipeline requires an exclusive-writer operating contract.
Job concurrency settings alone do not prevent external writers.

## 4. Declarative Deployment

Workflow configuration is maintained in:

- databricks.yml
- resources/retail_cdc_lakehouse.job.yml

Deployment uses Databricks Declarative Automation Bundles.

The existing workflow was bound to the bundle-managed resource
without creating a duplicate job.

The deployment lifecycle includes:

1. Bundle validation.
2. Deployment plan review.
3. Bundle deployment.
4. Workflow execution.
5. Business acceptance validation.

The deployment target is dev.

Failure notification recipients are supplied through a bundle
variable rather than hardcoded in the resource configuration.

## 5. Portable Notebook Execution

The deployed project location is passed to each workflow
notebook through the project_root task parameter.

Notebooks validate the project directory and resolve reusable
Python modules before importing application code.

Configuration loading uses the resolved project directory.

This supports bundle-managed execution without hardcoded
user-specific workspace paths.

## 6. Incremental CDC Acceptance

A fourth CDC file was introduced into the landing directory:

cdc/orders_cdc_004.csv

The file contained one UPDATE event, E00016, with sequence 2016,
changing order O00001 from COMPLETED to CANCELLED.

Bronze processing results:

- Discovered files: 7
- Input records: 646
- Accepted records: 1
- Replay records: 645

Silver CDC processing results:

- Input events: 1
- Accepted events: 1
- Rejected events: 0
- Duplicate events: 0
- Stale events: 0
- Orders requiring merge: 1
- Event ledger records inserted: 1

Gold persistence updated the affected fact record and four
revenue aggregation records. Unchanged dimensions were preserved.

## 7. Financial Reconciliation

| Metric | Baseline | After cancellation |
|---|---:|---:|
| Total orders | 503 | 503 |
| Active orders | 500 | 500 |
| Soft-deleted orders | 3 | 3 |
| Revenue-eligible orders | 138 | 137 |
| Units sold | 457 | 453 |
| Total order amount | 154651.53 | 154651.53 |
| Total revenue | 42788.83 | 42654.91 |

Revenue reduction: 133.92.

The cancellation affected eligible revenue without physically
deleting the order.

## 8. Failure Recovery

Workflow recovery was validated through:

- Controlled final-validation failure.
- Restoration of the Gold batch parameter.
- Native Databricks job repair.
- Preservation of successful upstream task execution.
- Actual failure email notification delivery.
- Resolution of bundle-deployed Python import failures.
- Successful redeployment and task-level recovery.

The repaired bundle-managed workflow completed all six tasks
successfully.

## 9. Final Acceptance

- Source notebook project-root verification: 6/6 PASS.
- Infrastructure table verification: 21/21 PASS.
- Workflow task execution: 6/6 PASS.
- Runtime business validation: 8/8 PASS.
- Gold publication status: PUBLISHED.
- Previously published incremental batch preserved.
- Total revenue: 42654.91.
- Units sold: 453.

## 10. Operational Boundaries

- The implementation is validated in Databricks Free Edition
  using the development environment.
- Workflow execution is manually triggered.
- Automated CI/CD deployment and separate QA and production
  environments are not implemented.
- Production deployment requires appropriate access controls
  and an exclusive-writer execution policy.
- Published Delta snapshot availability depends on retention
  policies.
- Gold computation reconciles the source snapshot, while
  business persistence applies only necessary changes.
- Maintenance-only Delta version changes can trigger
  additional Gold reconciliation without business changes.

## 11. Implementation Status

Development workflow orchestration, incremental processing,
deployment, monitoring, recovery and business acceptance:
COMPLETE.