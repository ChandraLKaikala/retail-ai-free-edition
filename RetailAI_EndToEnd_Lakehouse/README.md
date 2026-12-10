# RetailAI End-to-End Lakehouse

An end-to-end retail lakehouse project built for **Databricks Free Edition**, demonstrating data engineering, data quality, analytics, machine learning, GenAI, streaming, and runtime validation in one integrated workflow.


## What This Project Demonstrates

This project follows a practical retail data lifecycle:

```text
Synthetic Retail Data
        |
        v
   Bronze Layer
        |
        v
   Silver Layer
        |
        v
    Gold Layer
        |
        +-------------------+-------------------+
        |                   |                   |
        v                   v                   v
 Data Quality          ML / MLflow         GenAI Agent
        |                                       |
        +-------------------+-------------------+
                            |
                            v
                 Realtime / Lakeflow
                            |
                            v
                  Runtime Validation
```

The implementation uses Unity Catalog objects, Delta tables, PySpark, MLflow, Structured Streaming with `Trigger.AvailableNow()`, and a triggered Lakeflow pipeline.

## Repository Contents

This folder contains 13 Databricks Python notebook source files plus this README.

| Order | File | Purpose |
|---|---|---|
| 1 | `00_setup.py` | Creates governed schemas, metadata-driven quality rules, monitoring objects, and the Unity Catalog volume |
| 2 | `01_bronze_ingestion.py` | Generates deterministic synthetic retail data and writes 326,308 rows across 15 Bronze Delta tables |
| 3 | `02_silver_gold_pipeline.py` | Builds typed Silver facts/dimensions and business-facing Gold analytics |
| 4 | `03_data_quality_checks.py` | Executes the metadata-driven data-quality framework and records results/history |
| 5 | `04_ml_training.py` | Trains retail ML workloads and tracks model experiments with MLflow |
| 6 | `05_genai_agent.py` | Implements a grounded retail assistant with tool routing, knowledge retrieval, SQL guardrails, safety controls, and evaluation |
| 7 | `06_realtime_streaming.py` | Simulates incremental order events and processes them with Structured Streaming `AvailableNow` |
| Lakeflow task | `06B_lakeflow_pipeline_source.py` | Defines the triggered Lakeflow pipeline run by the bundle job |
| 8 | `07_runtime_validation.py` | Performs end-to-end checks across data, quality, ML, GenAI, streaming, and Unity Catalog resources |
| 9 | `09_maintenance.py` | Optimizes and vacuums the 11 owned Delta tables after runtime validation |
| Reference | `08_DAB_DEPLOYMENT_GUIDE.py` | Explains deployment through a companion Databricks Declarative Automation Bundle (DAB) |
| Interactive | `AGENT_CHAT.py` | Notebook-based interactive interface for querying the grounded retail agent |
| Dashboard | `RESULTS_DASHBOARD.py` | Results dashboard covering executive KPIs, sales, Customer 360, ML outputs, inventory, data quality, agent evaluation, and realtime/streaming metrics |

## Recommended Manual Run Order

To reproduce the deployed run manually, use this sequence:

```text
00_setup
   ↓
01_bronze_ingestion
   ↓
02_silver_gold_pipeline
   ↓
03_data_quality_checks
   ↓
04_ml_training
   ↓
05_genai_agent
   ↓
06_realtime_streaming
   ↓
retail_ai_realtime_pipeline (trigger a Lakeflow refresh)
   ↓
07_runtime_validation
   ↓
09_maintenance
```

After the core pipeline is initialized, use `RESULTS_DASHBOARD.py` to review batch, ML, quality, agent, and realtime results, and use `AGENT_CHAT.py` to interact with the retail agent.

Do **not** execute `06B_lakeflow_pipeline_source.py` as a normal notebook. It imports `pyspark.pipelines` and is designed to run in Lakeflow pipeline context.

## Architecture

### Bronze — Raw / Source-Aligned Data

`01_bronze_ingestion.py` creates a deterministic synthetic retail dataset covering customers, products, orders, order items, payments, shipments, returns, inventory, reviews, and other retail domains.

The generator is designed to maintain valid order/customer relationships, coherent payment states, realistic returns, inventory constraints, and purchase-linked reviews. Setup creates the notebook run audit table only when absent, preserving prior run records.

### Silver — Curated Data

`02_silver_gold_pipeline.py` converts Bronze data into typed, reusable facts and dimensions suitable for downstream analytics and modeling.

### Gold — Business Analytics

The Gold layer produces business-facing datasets such as customer and product analytics. Revenue calculations are refund-aware, cancelled orders recognize zero revenue, and aggregations are structured to avoid many-to-many inflation.

### Data Quality

`00_setup.py` defines a metadata-driven quality-rule table covering checks such as:

- uniqueness and completeness
- referential integrity
- value validity
- temporal consistency
- financial reconciliation
- order/payment/return consistency

`03_data_quality_checks.py` executes those rules and records their outcomes for monitoring.

**DQ fix — `NOT IN` → `NOT EXISTS`:** the referential-integrity rules QR005, QR011, QR015, QR017, QR018, and QR021 use `NOT EXISTS` (correlated subquery) instead of `NOT IN`. `NOT IN` returns no rows — and can silently pass a broken check — when the compared column contains a `NULL`; `NOT EXISTS` is NULL-safe, so orphaned rows are actually detected. If you add a new referential-integrity rule, use the `NOT EXISTS` pattern, not `NOT IN`.

### Machine Learning & MLflow

`04_ml_training.py` classifies the synthetic churn label in the current customer snapshot, and demonstrates segmentation, anomaly detection, a demand baseline, and MLflow tracking. Churn candidates are selected on a stratified validation set, then the chosen model is refitted and evaluated on a separate customer holdout. Features and labels come from the same snapshot, so these metrics do not estimate future churn.

**Demand forecast — read this before quoting it:** the demand output in `04_ml_training.py` (`retail_ml.demand_forecast`) is a deterministic **90-day daily-average baseline**, not a calibrated forecast. For each product it takes total units over the last 90 days, divides by 90, and projects that daily average over the next 30 days (`forecast_method = '90d_calendar_daily_average_baseline'`, `forecast_period = 'next_30d_baseline'`), with a stability score based on how many of those 90 days had orders and how variable daily units were. It has no seasonality, trend, price/promotion, or uncertainty modelling, and it must not be presented as a predictive forecast or used for ordering decisions without a real forecasting model.

### GenAI / Agent Layer

`05_genai_agent.py` implements a grounded retail assistant that operates over project data and knowledge. The design includes tool routing, knowledge retrieval, guarded read-only SQL behavior, safety filtering, and evaluation.

The agent's lexical retrieval splits documents into windows of up to 500 words.

`AGENT_CHAT.py` provides an interactive notebook interface for questions such as sales summaries, customer insights, inventory risk, data-quality status, churn risk, and project knowledge.

### Realtime Processing

`06_realtime_streaming.py` is the **default realtime path**. It uses a Unity Catalog Volume as the landing location for finite incremental event batches. Structured Streaming consumes newly available files with `Trigger.AvailableNow()`, updates Bronze/Silver realtime data, and maintains minute-level Gold sales metrics (`retail_gold.live_sales_minute`).

This approach provides a repeatable streaming demonstration without requiring an indefinitely running notebook stream. Re-run the notebook to simulate the next batch of events.

### Lakeflow Pipeline

`06B_lakeflow_pipeline_source.py` defines the managed Lakeflow implementation:

- Auto Loader ingestion
- streaming Bronze data
- data-quality expectations
- streaming Silver transformations
- a Gold minute-level materialized view

The scheduled job runs `06_realtime_streaming.py` and then triggers the managed Lakeflow pipeline before runtime validation. The Lakeflow update stops after processing available data. Its minute-level materialized view is in `retail_realtime`; the notebook streaming path maintains `retail_gold.live_sales_minute`.

### Results Dashboard

The [Retail Gold Explorer](https://dbc-11dcf304-ed66.cloud.databricks.com/sql/dashboardsv3/01f1f3f5de841caaa89e51a2e31acf82) is a Workspace draft that matches the dashboard definition in GitHub. Bundle sync excludes that definition to avoid creating a duplicate. The [Retail Databricks App](../extensions/app/README.md) presents live metrics and recent notebook history separately.

`RESULTS_DASHBOARD.py` provides a consolidated notebook dashboard over the project outputs. It includes executive KPIs, recent revenue by channel, Customer 360, churn-risk distribution, customer segments, anomaly results, demand baseline, inventory health, data-quality results, agent evaluation/interactions, live sales, and streaming health. Run the numbered pipeline notebooks first; run `06_realtime_streaming.py` before expecting live streaming views.

### Runtime Validation

`07_runtime_validation.py` verifies that the major components connect correctly. Validation includes object existence, referential and financial consistency, data-quality execution, ML coverage, GenAI evaluation, streaming output, and the governed Unity Catalog volume. Check `retail_monitoring.validation_results_latest` and `validation_results_history` for individual outcomes. Failures in the `core` or `objects` categories fail the job task. Other failures are logged and can coexist with a successful job status.

## Databricks Free Edition Design

The project intentionally uses patterns suitable for the Free Edition implementation represented by these notebooks:

- Python / PySpark notebook sources
- Unity Catalog schemas, managed Delta tables, and a managed Volume
- serverless-oriented execution
- no dependency on DBFS root for streaming landing/checkpoint paths
- finite `AvailableNow` streaming runs
- no external API requirement for the generated dataset and local grounded-agent workflow

Free Edition limits respected by the bundle and the notebooks:

- **Serverless only** — no custom clusters, no GPU, no job clusters in the DAB job or pipeline.
- **Max 5 concurrent job tasks per account** — the DAB job runs its 10 tasks strictly sequentially (`depends_on` chaining), with `max_concurrent_runs: 1`.
- **1 active Lakeflow pipeline per pipeline type** — exactly one pipeline is defined (`retail_ai_realtime_pipeline`).
- **1 SQL warehouse, 2X-Small** — the standalone `sql/maintenance.sql` can be run manually on that warehouse (see below); the DAB job runs maintenance itself as its 10th and final task, so nothing in the bundle provisions another warehouse.
- **No R / Scala, no provisioned model serving** — Python/PySpark only; ML models are logged and registered with MLflow, not served from a provisioned endpoint.

## Deploying with Databricks Asset Bundles (DAB)

The repo root contains a Databricks Asset Bundle — `databricks.yml` plus `resources/job.yml` and `resources/pipeline.yml` — so the notebooks can be deployed and run as a job instead of executed manually one by one. `08_DAB_DEPLOYMENT_GUIDE.py` explains the same deployment in notebook form; the bundle files at the repo root are the deployable source of truth.

The bundle deploys outside the Git folder, under `/Workspace/Users/<user>/.bundle/retail_ai_free_edition/<target>`, following the pattern used in `ChandraLKaikala/JohnSnowDatabricks`. The Git checkout itself stays clean.

### Prerequisites

- Databricks CLI installed and authenticated to the target workspace (`databricks auth login`, or a configured profile).
- A writable Unity Catalog catalog for the project tables. The bundle variable `target_catalog` defaults to `workspace`; override it with `--var="target_catalog=<your catalog>"` or by editing the default in `databricks.yml`. Never point it at the Marketplace catalog.

### Deploy and run (Free Edition target)

For an existing Workspace deployment, verify the resource mappings and review the plan before applying it. See the [deployment runbook](../docs/DATABRICKS_CI_CD.md).

```bash
# From the repo root. Validate the bundle first — this catches YAML
# and reference errors before anything is deployed.
databricks bundle validate -t free

# Inspect the plan, especially resource IDs and the daily schedule.
databricks bundle plan -t free -o json > retail-bundle-plan.json

# Apply the reviewed plan.
databricks bundle deploy -t free --plan retail-bundle-plan.json

# Run the end-to-end job on demand outside its daily 10 p.m. Central run.
databricks bundle run -t free retail_ai_e2e_job
```

What those commands create:

| Resource | Name | Behaviour |
|---|---|---|
| Job | `retail_ai_e2e_job` | Sequential serverless job: `00_setup` → `01_bronze_ingestion` → `02_silver_gold_pipeline` → `03_data_quality_checks` → `04_ml_training` → `05_genai_agent` → `06_realtime_streaming` → Lakeflow refresh → `07_runtime_validation` → `09_maintenance`. `max_concurrent_runs: 1`; retries 1 (0 for the validation and maintenance tasks). The `free` target runs daily at 10 p.m. Central. |
| Lakeflow pipeline | `retail_ai_realtime_pipeline` | Serverless, **triggered-only** (`continuous: false`), from `06B_lakeflow_pipeline_source.py`, into catalog `${var.target_catalog}`, schema `retail_realtime`. |

`06B_lakeflow_pipeline_source.py` is not a task in `retail_ai_e2e_job` — it cannot run as a normal notebook. To iterate on the pipeline, edit the `06B` source, then `databricks bundle deploy -t free` and run `databricks bundle run -t free retail_ai_realtime_pipeline`.

Use `-t dev` instead of `-t free` for a development deployment; both targets use `mode: development` and the same `.bundle/` root path pattern.

## Continuous Integration (CI)

The [GitHub Actions workflow](../.github/workflows/static-checks.yml) runs notebook syntax and bundle contract tests for pull requests and pushes to `main`. The deployment job uses the live `free` target to run authenticated bundle validation, apply the reviewed plan, and deploy a snapshot to the existing Retail App. Dispatch the workflow on `main` for an explicit deployment. For automatic deployments on pushes to `main`, set `DATABRICKS_DEPLOY_ENABLED` to `true`. Both paths require passing tests and the two `databricks-free` environment secrets.

The [verified workflow run for commit `6be485b`](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/48465845730) passed validation and skipped deployment. See the [deployment runbook](../docs/DATABRICKS_CI_CD.md) for the GitHub environment setup, live resource IDs, and manual verification steps.

## Maintenance — Delta OPTIMIZE and VACUUM

Maintenance runs as the **10th and final task of `retail_ai_e2e_job`** (`09_maintenance.py`, task key `maintenance`, after `07_runtime_validation`). It runs `OPTIMIZE` and then `VACUUM RETAIN 168 HOURS` (7 days) on the main Bronze, Silver, Gold, and ML tables:

- Bronze: `retail_bronze.customers`, `orders`, `order_items`, `products`
- Silver: `retail_silver.fact_orders`, `dim_customers`
- Gold: `retail_gold.customer_360`, `product_kpis`, `data_quality_kpi`, `live_sales_minute`
- ML: `retail_ml.churn_predictions`

`sql/maintenance.sql` holds the same 11 statements as a standalone reference: run it manually on the 2X-Small SQL warehouse (replacing the `workspace.` catalog prefix with your target catalog) only if you need to maintain the tables outside a job run — e.g. after a large ingestion / realtime run without re-running the whole job. Do not run it while the DAB job is running: `VACUUM` must not race a writer.

Save exact row counts for investigations with `report_row_counts=true`. Scheduled maintenance skips those additional scans.

**Warning: `VACUUM` is not undoable.** It permanently deletes unreferenced Delta data files, so time travel to versions older than the retention threshold is lost. The file deliberately uses `RETAIN 168 HOURS` (7 days) — never `RETAIN 0 HOURS` — and it must only be run when no job or stream is writing to the table being vacuumed. Read the header comment in `sql/maintenance.sql` before running it.

## Getting Started

1. Import or clone the project into a Databricks workspace.
2. Run `00_setup.py` and select the target catalog when prompted.
3. Execute the core notebooks in the recommended order above.
4. Check the output of `07_runtime_validation.py` and the final `09_maintenance.py` task.
5. Check the current validation and run history before relying on displayed results.
6. Open `RESULTS_DASHBOARD.py` to review project results.
7. Open `AGENT_CHAT.py` to explore the agent interactively.

The notebooks use a catalog widget and default to the current catalog when available.

Alternatively, deploy with the DAB bundle (see "Deploying with Databricks Asset Bundles" above) and run `retail_ai_e2e_job` instead of executing the notebooks manually.

## Key Technologies

**Databricks · Apache Spark / PySpark · Delta Lake · Unity Catalog · Structured Streaming · Lakeflow · MLflow · Machine Learning · GenAI · Data Quality · Medallion Architecture**

## Scope

In the December 10 demonstration, the deployed job scored 10,000 synthetic customer records and automatically published churn v14 and segmentation v13. All 22 registered artifact files matched their originating MLflow files by SHA-256. The full job finished in 614 seconds. These measurements describe that run and its input size. [Databricks run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/811838708955398/runs/838735261865275)

This repository is a portfolio/demo implementation intended to demonstrate how multiple data and AI workloads can be connected into a coherent retail lakehouse architecture. Synthetic data is used so the project can be explored without external source systems or proprietary datasets.

## Project Structure

```text
.
├── databricks.yml
├── dashboards/
│   └── retail_gold_explorer.lvdash.json
├── docs/
│   └── DATABRICKS_CI_CD.md
├── extensions/
│   └── app/
├── resources/
│   ├── job.yml
│   └── pipeline.yml
├── sql/
│   └── maintenance.sql
├── RetailAI_EndToEnd_Lakehouse/
│   ├── 00_setup.py
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_gold_pipeline.py
│   ├── 03_data_quality_checks.py
│   ├── 04_ml_training.py
│   ├── 05_genai_agent.py
│   ├── 06_realtime_streaming.py
│   ├── 06B_lakeflow_pipeline_source.py
│   ├── 07_runtime_validation.py
│   ├── 08_DAB_DEPLOYMENT_GUIDE.py
│   ├── 09_maintenance.py
│   ├── AGENT_CHAT.py
│   ├── RESULTS_DASHBOARD.py
│   └── README.md
└── tests/
    └── (CI test suite — see "Continuous Integration (CI)")
```

---

Built as an end-to-end demonstration of modern retail data engineering, analytics, ML, GenAI, and realtime processing on Databricks.

## Model publishing status

The training task writes scored tables and logs the selected models to the
MLflow experiment. The bundle gives the training task its own serverless
environment with MLflow Skinny 2.22.4 and Databricks SDK 0.174.0. Together
with the notebook's SDK artifact-upload setting, these versions publish the
model files through the workspace Files API. Use the same dependencies for
interactive runs that need to publish models.

Unity Catalog publishing has a separate outcome. Look at
`retail_monitoring.pipeline_runs.error_message` for the `04_ml_training` row.
If an earlier version of a model remains pending, training skips another
publish attempt for that model to avoid accumulating incomplete versions.
Inspect the pending version and retain the last ready version. Once the
pending registration is resolved, the next training run can publish again.

The [verified training run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/87878353835231) scored 10,000 rows and logged skipped publishing for pending churn versions 10 and 11 and segmentation version 10. The run created no new Unity Catalog model versions. Version 9 was ready for both models at verification time.

On December 10, 2026 UTC, the three pending versions were recovered from
their original MLflow runs. Unity Catalog subsequently reported churn versions
10 and 11 and segmentation version 10 as `READY`. Each registered artifact
directory contained 11 source files whose contents were verified by SHA-256.
Recovery used the workspace Files API to upload to the existing model versions.
These checks cover the recovered versions. Verify the registry status and run
history separately when a later training run publishes a new model.

The [pinned-environment verification run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/822466975790051)
scored 10,000 rows, left the publishing error field empty, and automatically
published churn version 13 and segmentation version 12 as `READY`.

### Databricks Genie

The standalone **Retail AI Agent** uses curated Gold tables for sales, data
quality, and model anomaly reporting. Its versioned configuration, sample
questions, and example SQL are in
[`extensions/genie/retail_ai_space.json`](../extensions/genie/retail_ai_space.json).
Apply changes to the existing Genie space with the Genie API and verify its
configuration and a sample answer. The Flask app's rule-based chat is a separate
interface. Bundle file sync copies the JSON without updating the Genie space.
