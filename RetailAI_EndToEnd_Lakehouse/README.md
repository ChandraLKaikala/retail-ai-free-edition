# RetailAI End-to-End Lakehouse

An end-to-end retail lakehouse project built for **Databricks Free Edition**, demonstrating data engineering, data quality, analytics, machine learning, GenAI, streaming, and runtime validation in one integrated workflow.


## What This Project Demonstrates

This project follows a practical retail data lifecycle:

```mermaid
flowchart TD
    Seed["Synthetic retail generator"] --> Bronze["Bronze source rows and receipts"]
    Bronze --> Curate["Silver facts and Gold marts"]
    Curate --> Quality["Quality gate and publication marker"]
    Quality --> ML["Weekly model release and daily scoring"]
    Quality --> Landing["Finite order-event landing files"]
    Landing --> Stream["AvailableNow or on-demand Lakeflow"]
    ML --> Read["Dashboards, notebook tools, Flask app and Genie"]
    Quality --> Read
    Stream --> Read
    ML --> Validate["Runtime acceptance checks"]
    Stream --> Validate
```

The source implements a synthetic portfolio demonstration. The December 14,
2026 audit reviewed every tracked file and ran offline checks; current native
Databricks execution, sharing and deployed source identity remain blocked by
workspace access. See [the acceptance report](../FINAL_ACCEPTANCE_REPORT.md).
Historical December 10 run results below are preserved as prior recorded
observations and were not independently reverified during this audit.

The implementation uses Unity Catalog objects, Delta tables, PySpark, MLflow, Structured Streaming with `Trigger.AvailableNow()`, and a triggered Lakeflow pipeline.

## Repository Contents

This folder contains 13 Databricks Python source notebooks, thirteen helper modules, and this README. The original nine helpers define publication, quality, score, streaming policy and metrics, forecast, agent, knowledge and isolated-scenario contracts. Four optional v2 helpers add the exact USD monetary contract, monetary historical comparison, shared stream reconciliation and immutable isolated candidate preparation. They do not alter the active daily defaults or checkpoints; see [money migration](../docs/MONETARY_MIGRATION.md) and [stream migration](../docs/RETAIL_REALTIME_PARITY.md).

| Order | File | Purpose |
|---|---|---|
| 1 | `00_setup.py` | Creates governed schemas, metadata-driven quality rules, monitoring objects, and the Unity Catalog volume |
| 2 | `01_bronze_ingestion.py` | Initializes or adopts the historical snapshot and loads 30 orders, 30 items, and 30 payments per UTC business date |
| 3 | `02_silver_gold_pipeline.py` | Merges changed Silver facts and affected Gold keys, then marks the candidate ready for quality verification |
| 4 | `03_data_quality_checks.py` | Executes reviewed quality rules, records results/history, and publishes the reconciled candidate only after blocking checks pass |
| 5 | `04_ml_training.py` | Trains retail ML workloads and tracks model experiments with MLflow |
| On demand | `05_genai_agent.py` | Implements a grounded retail assistant with tool routing, knowledge retrieval, SQL guardrails, safety controls, and evaluation |
| 6 | `06_realtime_streaming.py` | Simulates incremental order events and processes them with Structured Streaming `AvailableNow` |
| On-demand Lakeflow | `06B_lakeflow_pipeline_source.py` | Defines the independently triggered Lakeflow alternative |
| 7 | `07_runtime_validation.py` | Performs end-to-end checks across data, quality, ML, GenAI, streaming, and Unity Catalog resources |
| 8 | `09_maintenance.py` | Checks the weekly maintenance window and maintains 11 owned Delta tables |
| Reference | `08_DAB_DEPLOYMENT_GUIDE.py` | Explains binding, reviewing and approving the repository-root Declarative Automation Bundle (DAB) |
| Interactive | `AGENT_CHAT.py` | Notebook-based interactive interface for querying the grounded retail agent |
| Dashboard | `RESULTS_DASHBOARD.py` | Results dashboard covering executive KPIs, sales, Customer 360, ML outputs, inventory, data quality, agent evaluation, and realtime/streaming metrics |

## Incremental ingestion

Daily receipts must have a valid business date, a matching `daily_YYYYMMDD` ID and a recognized processing status. Catch-up rejects conflicting or incomplete cutover receipts before recovering batches.

Curation control rows now include the candidate transformation version in their readback identity. Invalid control states or duplicate batch membership block acceptance; the initial and final readbacks must match the requested candidate rather than only its publication ID.

A fresh catalog initializes deterministic history through September 21, 2026. The bundle adopts existing Bronze tables in place after verifying nonempty unique keys in all 15 inputs and contiguous, valid observed order dates. For existing daily manifests, the first recorded daily date establishes the automatic catch-up start. For a new deployment, catch-up starts after the historical snapshot. Scheduled runs recover up to seven oldest missing or interrupted UTC business dates per run. Explicit manual dates process a single batch. Each date adds 30 synthetic orders, 30 matching items, and 30 payments.

`retail_monitoring.ingestion_manifest` tracks `STARTED`, `BRONZE_WRITTEN`, `TRANSFORMED`, and `CURATED`. Bronze verifies its writes before advancing. Silver checks the reviewed Bronze registration and order date rules before opening a curation publication. A failed preflight leaves the existing publication and serving data in place. Correct the upstream input and rerun the existing job. Silver reconciles each of the three daily cohorts, and its persisted affected keys support recovery after a partial publication or order correction. A correction that empties a date/channel group removes that stale Gold row. Incremental matching uses the same null-safe key semantics as the Delta merge, including for legacy rows with unknown channel. The curation revision advances so existing aggregates are rebuilt on the first successful run after deployment. The curation publication records its revision, generation, and exact manifest membership. It moves through TRANSFORMING, VERIFYING and PUBLISHED. Quality checks can publish only the generation they observed before validation. A rerun replays any transformed batches left by a previous attempt. Increment the reviewed curation revision when changing a transform so the next run refreshes its existing outputs. Data quality publishes temporal coverage only after transformation and blocking checks pass. The `ingestion_date_coverage` view includes observed historical dates and quality-approved daily dates. A daily batch awaiting reconciliation is excluded even when its date overlaps the historical snapshot.

Discounts and taxes round half up; quality checks compare discounts in decimal cents with one cent of historical rounding tolerance. For repair, supply an existing explicit `business_date` and `reconcile_batch=true`, then rerun Silver/Gold and data quality. AvailableNow reuses the stable landing files and its checkpoint, and creates up to seven missing quality-approved daily files on each scheduled run. Earlier dates receive an event timestamp on their business date. The reader uses a 100-file microbatch limit and retains eligibility of previously landed files beyond the default one-week lookback. AvailableNow records attempts by invocation and checkpoint generation. Metrics distinguish raw attempts, valid distinct events, inserts, rows recovered from a failed microbatch, previously committed events, and rejects. Malformed or invalid records leave counts by file and reason in the quarantine table. Run monitoring reports committed Bronze inserts, including zero on a drained replay.

The seeded quality catalog has 40 reviewed checks. Setup adds missing rules and migrates legacy financial check SQL only when it matches the previous shipped definition. Operator settings for severity, thresholds and enabled rules are retained. Stored severity must be exactly `critical`, `error`, `warning`, or `informational`; missing or unrecognized values fail the gate. Changes to executable rule SQL require repository review. Empty datasets and invalid rule definitions block publication; reviewed diagnostic queries record bounded match counts for supported checks. Each new diagnostic row preserves its rule, dataset, field and run so an authorized operator can investigate the source. Counts are capped at 10 and stored in the existing `quality_failure_samples` table. Historical rows can still contain sample values.

For capacity review, ingestion and publication manifests are recovery records, prediction history is required for temporal outcomes, and streaming attempts are needed to distinguish unresolved failures. The maintenance job compacts owned serving tables and preserves those histories. Review their sizes and label-maturity windows before any separate history retention operation. The daily demo uses one line and one payment per new order. The scheduled profile keeps its original retail order shape and temporal labels. The optional expanded profile uses separate batch IDs and per-table reconciliation. AvailableNow and Lakeflow remain separate because their update semantics differ.

### Expanded scenarios in an isolated catalog

Expanded fixture generation requires a complete `retail_demo_*` catalog identifier, an explicit business date, and disabled catch-up. The generator accepts only integer revisions 1 or 2.

Use a writable Unity Catalog whose name begins with `retail_demo_`. Run setup, then run Bronze with `scenario_profile=expanded_v1`, an explicit UTC `business_date` after September 22, 2026, and `catch_up=false`. Revision 1 adds three orders, five line items, three payments, one approved late return, and one synthetic record each for customer and product. The cancelled order has a refunded payment and the returned order belongs to the previous order date. This profile leaves the scheduled `workspace` scope and its temporal coverage untouched.

To exercise an incremental customer and product correction, rerun that exact isolated batch with `reconcile_batch=true` and `scenario_revision=2`, then rerun Silver/Gold and data quality. The profile keeps business keys and historical order prices stable while revising the synthetic customer and product attributes. Replays use the same record IDs and expected counts. A stored revision cannot be replaced without explicit reconciliation. Expanded product batches also refresh supplier product counts. To repair an already-curated isolated batch affected by the earlier skipped supplier refresh, explicitly reconcile that same batch and rerun curation and quality; the normal daily profile does not create products.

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
06_realtime_streaming
   ↓
07_runtime_validation
   ↓
09_maintenance
```

Run `05_genai_agent.py` on demand for the grounded assistant demo. To exercise managed streaming, start `retail_ai_realtime_pipeline` from Jobs & Pipelines. After the core pipeline is initialized, use `RESULTS_DASHBOARD.py` to review batch, ML, quality, agent, and realtime results, and use `AGENT_CHAT.py` to interact with the retail agent.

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

A rule execution error leaves its violation count, passed count and failure rate unknown. It cannot report untested rows as passing. The quality gate still blocks publication when a rule cannot be evaluated.

Reviewed validity checks count missing numeric, categorical and country-code values as violations, rather than letting SQL UNKNOWN skip them. The setup task updates only exact previous built-in SQL text; custom rule metadata is preserved.

Quality thresholds must be finite percentages between 0 and 100. The gate compares unrounded violation proportions (including zero-tolerance rules); display rounding cannot turn a genuine failure into a pass.

`00_setup.py` defines a metadata-driven quality-rule table covering checks such as:

- uniqueness and completeness
- referential integrity
- value validity
- temporal consistency
- financial reconciliation
- order/payment/return consistency

`03_data_quality_checks.py` executes those rules and records their outcomes for monitoring.

**DQ fix — `NOT IN` → `NOT EXISTS`:** the referential-integrity rules QR005, QR011, QR015, QR017, QR018, and QR021 use `NOT EXISTS` (correlated subquery) instead of `NOT IN`. `NOT IN` returns no rows — and can silently pass a broken check — when the compared column contains a `NULL`; `NOT EXISTS` is NULL-safe, so orphaned rows are actually detected. If you add a new referential-integrity rule, use the `NOT EXISTS` pattern, not `NOT IN`.

### Machine learning and MLflow

The daily ML task uses order placement dates to predict synthetic inactivity over the following 30 days. Each training, validation and test window ends before the next observation date. Customers can appear at successive cutoffs. Features use counts, active days and recency available at the cutoff. Current status and subsequent refunds are excluded. Each window collects at most 4,000 deterministic customer samples. The candidate and incumbent are gated at the third chronological cutoff, 60 days before the data watermark. The final cutoff, 30 days before the watermark, is used only for reporting. New releases log precision, recall, balanced accuracy, Brier score, confusion counts and cohort-level results for inactivity, light activity and frequent activity. Cohorts with one observed class report sample counts and prevalence. These measures describe the synthetic order simulator.

Scoring uses the latest uninterrupted 90-day interval in the curated ingestion coverage view. Weekly training requires 210 consecutive covered dates across its four feature and outcome windows. A missing date moves the eligible cutoff back and increases the reported source age. Training and scoring use customers recorded as registered by the cutoff. Removed master records cannot be reconstructed without an independently retained customer history.

The read-only ML retention reviewer rejects partial inventory responses and attempts to cancel an unfinished SQL statement after a 90-second polling budget or polling failure. It never deletes artifacts; SDK transport timeouts remain separate from the polling budget.

The first eligible run of each UTC week trains the models. Held-out average precision must exceed the always-inactive prevalence baseline. The candidate must detect positive outcomes and stay within 0.02 of the prior verified model's F1 and average precision on that same cutoff. Subsequent runs of the same week reuse the committed release. If training, registration or artifact loading fails, daily inference attempts to load the entire previous verified release. A successful fallback records the exception type in pipeline monitoring; a missing or unreadable fallback fails the task. The task loads the exact registered churn and segmentation versions, checks sample predictions, and verifies the anomaly run artifact before committing all three references in one Delta release row. Subsequent runs reuse that row. Distributed daily inference uses batches of up to 512 customers per sklearn call. Each prediction carries the churn version, original MLflow run, feature cutoff and scoring timestamp. Publication rejects nonfinite scores and prediction flags that disagree with the model's scoring thresholds. Forward labels remain null until observations mature.

Product demand compares an eight-week weekday mean, an unseasonal eight-week mean and a repeated last week. Publication and runtime validation both reconcile the selected method and its minimum MAE and reject nonfinite unit or error evidence. The baseline requires 84 consecutive certified historical dates before interpreting days with no sales as zero. It uses the same pinned Delta order snapshot as scoring and pins order items and products under the same completed curation publication and rechecks their physical Delta identities during pinning. Runtime validation reads the same exact active forecast version for lineage and product reconciliation. Each product uses the lowest historical rolling-window MAE, with ties favoring the simpler unseasonal mean. Three historical 7-day rolling windows measure per-product daily mean absolute error. A separate final seven-day window reports mean signed error and WAPE for the chosen method. Zero holdout demand yields null WAPE. The output covers the next 30 days and excludes promotions and price changes. Each row records the forecast origin, target bounds, history start, measured backtest and holdout day counts, curation ID and version, and all three source Delta versions. Reproduction requires retaining those versions under the existing Delta retention policy. `retail_gold.model_monitoring` provides held-out F1 and average precision, order frequency shift relative to the training distribution, score time and source age. `retail_ml.churn_monitor_sample` keeps up to 1,000 predicted customers per cutoff and model version. If rescoring changes the eligible population, existing slots remain occupied and only unseen customers can fill vacancies. Full or historically oversized cohorts accept no more rows. No history is deleted. The active monitoring view reports unknown held-out and drift values when the newest release receipt is tied, undated, or future-dated. The owner can migrate the exact prior view in place during scoring. A custom or unreadable definition is preserved for manual review. Keep independent view writers out of this step. The first issued score per customer, cutoff and model version keeps its scoring run, training run and curation publication ID. Retries and later same-date scores preserve that evidence. Older samples keep unknown lineage as null. After all 30 subsequent dates are certified as covered, inference reconciles inactivity even for previously observed rows. Late changes to orders or coverage can revise or withdraw a label. `retail_ml.model_monitor_history` preserves each cutoff and version, including delayed sample counts and realized F1. Monitoring history inserts name and map their columns explicitly so additive schema changes do not shift historical values. New versions have zero matured rows until sufficient future data arrives.

### GenAI / Agent Layer

The implemented assistant uses deterministic routing, reviewed SQL tools, lexical retrieval and authored guide responses. It does not call a generative language model or provide a complete retrieval-augmented generation system.

Validation and chunking use explicit Unicode whitespace ranges. Check both the aggregate validation and the generated chunks when changing the expression, since regex options can behave differently across SQL execution plans.

After upgrading the indexer, run the optional notebook `05_genai_agent.py` once with a new evaluation ID and the reviewed source digest. It rebuilds `document_chunks` from the original active Bronze documents. Redeploying the source alone leaves existing chunks unchanged. The indexer collapses Unicode whitespace, preserves words and punctuation, and rejects whitespace-only content before replacing either index table. Check a known phrase from a source document in the rebuilt chunks before using lexical search in `AGENT_CHAT.py`.

The manual agent validates active document IDs and source content before replacing its normalized knowledge tables. It supports unfiltered net revenue, recognized-order AOV and counts, cancellations, active customers, and predicted high churn risk. It asks for clarification on multiple supported intents and declines unsupported lists, observed churn, and gross revenue or profit. Scalar requests must match a complete reviewed question. Filters such as country, channel, status or date cannot silently fall back to company totals. The two grouped requests are revenue by channel and daily sales trends over 30 UTC days. Quality, score, and operations answers require bounded and recent evidence from the Retail tables. An unavailable query or empty evidence cannot count as a successful answer.

Quality answers require a positive integer rule count and the same nonblank evaluation run ID on the KPI and every rule summary. The agent checks the published percentage against rule counts using Spark’s half-up rounding to one decimal place. It checks unique rule IDs, reconciles PASS, FAIL and ERROR counts separately and rejects a passing gate with blocking rules or an empty dataset. Nonblocking warnings can coexist with a passing gate. A mismatched or malformed KPI yields `UNAVAILABLE`. A valid failed gate reports its actual status and counts.

In `05_genai_agent.py`, “Show customer segmentation” counts scored customers by purchase frequency from the pinned model snapshot. “List customers with net revenue above $1000.00” returns the top ten qualifying synthetic customer IDs and amounts. It excludes the cutoff itself and breaks ties by customer ID. Only a nonnegative dollar amount with up to ten integer digits and two decimal places is accepted. The query binds this value to static SQL. A valid inventory with zero matches is distinct from an unavailable inventory. The evaluation compares these results against distinct customer counts on canonical scores and net revenue summed from Silver orders.

The agent reports the binary churn flag at a probability of at least 50%. The results dashboard groups scores into display bands below 40%, 40% to below 70%, and 70% or higher. A 60% score is both flagged and in the middle band. Missing and invalid probabilities are unknown.

The manual agent answers covered procedure questions with cited [synthetic demo guides](retail_knowledge_guides.py) for returns, shipment delays, inventory and support. The guides describe existing tables and metrics and do not authorize business actions. Other knowledge searches return related chunks as excerpts and mark the response unsupported. The fixed evaluation checks expected routes and terminal statuses, exact guide citations and text, and analytical values reconciled to independent source queries. This fixture measures the authored cases. Each invocation runs the evaluation and persists a terminal receipt before raising a failed task. The interaction log contains repository-authored evaluation prompts only. Failed cases retain their IDs, routes and statuses while the log withholds unverified response text and citations.

For optional acceptance, supply a unique 32-character lowercase hexadecimal `evaluation_run_id` and the same reviewed deployed source SHA-256 as `deployed_source_revision` to both `05_genai_agent.py` and `07_runtime_validation.py`. Set `validate_optional_paths=true` on `07` after running the managed Lakeflow pipeline. Evaluation contract v10 checks the exact anomaly count, examples and historical notebook outcomes against [independent references](../docs/INTERACTIVE_READER_CONTRACTS.md#anomaly-and-operations-evaluation). It retains the exact quality answer checks and stores the quality run ID and gate on every case. A rerun of `03_data_quality_checks.py` requires a new evaluation even when curated data and scores are unchanged. The customer reconciliations and case IDs stay the same. A rejection, unsupported question or clarification must return the reviewed reply with no extra text, an empty evidence object and the expected safety flag. A matching route and status alone cannot pass these cases. Run a new evaluation after upgrading. The validator requires all authored cases exactly once and a successful receipt under that run ID within the prior 48 hours. The latest snapshot must contain only that invocation. Every case timestamp must fall between the recorded attempt start and finish, inclusive. A same-ID retry cannot reuse cases from before its own start. It also requires each managed output to exist and contain rows. The latest evaluation table holds a single invocation, so validate it before initiating another evaluation. Use the same ID for a retry of the same revision, and execute optional evaluations sequentially. The deployment operator supplies the reviewed revision identifier. Omitting it permits a manual demo run and cannot produce optional acceptance evidence.

`AGENT_CHAT.py` accepts questions of up to 2,000 characters. It supports rolling UTC sales windows of 1–90 days, including today, by explicit days or weeks, across all channels or one named channel (`web`, `mobile`, `store`). Results show observed dates only. Unsupported filters, comparisons and exclusions are rejected before reading sales. For example, “sales except web” never becomes web sales. Try “Show mobile sales for the last 2 weeks.” Range queries by month or exact date and forecast-specific questions are declined. Missing records, unsupported questions, and requests needing clarification have their own statuses. Customer profiles require one canonical ID. “Which customers are at high churn risk?” lists up to ten customers with predicted risk of at least 50%, highest first. The interactive list declines counts and additional filters. Use the manual agent for a count. For a cited shipping guide, ask “How do I handle a delayed shipment?” “Show critical stock” and “Show low stock” select their respective inventory bands. The list shows up to 15 product and warehouse rows. Inventory counts, location filters, and historical live-stream comparisons are declined. Chat questions and answers are displayed in the notebook. The notebook does not write a chat transcript table.

In interactive chat, “Show anomaly details” lists up to ten customers by descending anomaly score. “Show pipeline status” lists up to ten recorded notebook runs with end times. Anomaly, pipeline, quality, executive KPI and model summary reports have a fixed scope. Chat declines counts, dates and extra filters that these reports cannot apply. “How many anomalies?” and “Show anomalies for Canada” therefore return `UNSUPPORTED` before any customer data is read. For a customer profile, try “Show me customer C0000042”. A missing or ambiguous ID prompts clarification and a historical date is unsupported.

The routing, evaluation evidence checks, and chat input handling have offline regression tests. Live Databricks acceptance requires running the reviewed revision in the workspace.

### Realtime Processing

Runtime validation requires one unambiguous completed AvailableNow attempt for the workflow run and the current checkpoint generation. The receipt starts after target setup and landing, so check the Databricks task failure when no receipt was created. Zero event writes are valid for a successful replay.

`06_realtime_streaming.py` is the **default realtime path**. It uses a Unity Catalog Volume as the landing location for finite incremental event batches. Structured Streaming consumes newly available files with `Trigger.AvailableNow()`, updates Bronze/Silver realtime data, and maintains minute-level Gold sales metrics (`retail_gold.live_sales_minute`).

This approach provides a repeatable streaming demonstration without requiring an indefinitely running notebook stream. Identical event-ID replays are deduplicated; differing payloads with the same ID (within a microbatch or against retained Bronze) fail before serving writes and retain failed-attempt evidence. Investigate the original landing source and do not reset the checkpoint to bypass an identity conflict. For affected orders, Silver uses the latest event across retained Bronze, breaking timestamp ties by descending event ID, rather than selecting winners from the incoming microbatch alone. This also enables recovery when a previously committed equal-time winner differs from a legacy Silver row. Re-run the notebook to simulate the next batch of events.

### Lakeflow Pipeline

The managed pipeline preserves its existing Bronze and Silver event-history tables. Its existing Gold view selects one current event per order, using the same timestamp and event-ID ordering and sales calculation as AvailableNow. Replayed identical events do not increase sales, and an order that changes channel or minute contributes only to its current group. Conflicting payloads for an event ID fail the managed query. Both paths retain the existing cancellation accounting: cancelled order states still contribute to streaming sales, unlike batch Gold. The standard landing generator emits Completed orders. See the blocked historical migration in the December 14 audit before using these metrics for cancellation-aware accounting. Use the [read-only parity query](../docs/RETAIL_REALTIME_PARITY.md) after both have processed the same inputs.

Lakeflow applies the same event-field validity rules as the scheduled AvailableNow stream. It drops blank event or order IDs, unsupported channels, nonfinite amounts, negative tax, and records with missing status or source.

`06B_lakeflow_pipeline_source.py` defines the managed Lakeflow implementation:

- Auto Loader ingestion
- streaming Bronze data
- data-quality expectations
- streaming Silver transformations
- a Gold minute-level materialized view

The scheduled job runs `06_realtime_streaming.py` before runtime validation. The optional Lakeflow update processes available data on demand and maintains its own minute-level materialized view in `retail_realtime`. Scheduled AvailableNow owns `retail_gold.live_sales_minute`. Both paths read the same landing folder and keep separate progress. A December 10, 2026 read-only comparison found zero field differences across 7,500 shared order IDs with one Lakeflow event each. The current source shares canonical latest-order and identical-event replay semantics; native acceptance of that source revision is separate from the historical comparison.

### Results Dashboard

The [Retail Gold Explorer](https://dbc-11dcf304-ed66.cloud.databricks.com/sql/dashboardsv3/01f1f3f5de841caaa89e51a2e31acf82) is documented as a separately managed Workspace draft. Its current state and match to GitHub require live verification. Bundle sync excludes that definition to avoid creating a duplicate. The [Retail Databricks App](../extensions/app/README.md) presents live metrics and recent notebook history separately.

The chat, agent evaluation, validation and dashboard ML cells require one nonblank scoring run whose publication ID matches the published Silver and Gold data. A previous verified model can still be reused to score a new publication. When a refresh is interrupted, finish scoring the current publication before retrying evaluation. Rerun the dashboard churn risk cell before the segments and anomalies cells after a refresh.

`RESULTS_DASHBOARD.py` provides a consolidated notebook dashboard over the project outputs. It includes executive KPIs, recent revenue by channel, Customer 360, churn-risk distribution, customer segments, anomaly results, demand baseline, inventory health, data-quality results, agent evaluation/interactions, live sales, and streaming health. Run the numbered pipeline notebooks first; run `06_realtime_streaming.py` before expecting stream results. Each notebook dashboard query checks the same completed curation marker before and after materializing at most 1,000 rows. Different cells may show different completed generations. Curated notebook-chat answers use the same before/after guard; model labels follow the pinned scoring release, including fallback. These checks assume cooperative writers and do not create a cross-table transaction.

### Runtime Validation

The runtime validator reuses the reviewed Bronze rules for required order dates,
ship dates and actual deliveries, and return dates. Invalid required dates fail
the check, as do invalid supplied actual-delivery dates. The Silver shipment
projection records a null on-time flag when date evidence is missing or invalid.
It records false only for a valid late delivery. The curation revision
`retail-curation-v4` adopts those semantics on the next verified transformation.

Runtime validation checks both directions of Bronze/Silver order, Silver/Gold customer and ML customer membership, rejects duplicate/null serving keys, and checks prediction probabilities are finite and within [0, 1]. Equal row counts alone (including two empty datasets) cannot certify coverage. Forecast validation checks one row per product in the recorded Delta product snapshot, the current committed curation identity, uninterrupted dated support, a nonempty 30-day forecast, 21 observed backtest days, a separate 7-day holdout, and a valid forecasting method. On upgrade, run the existing ML task before running runtime validation so the serving table contains the new lineage columns.

`07_runtime_validation.py` verifies that the major components connect correctly. Validation includes object existence, completed ingestion manifests, referential and financial consistency, data quality, ML coverage, AvailableNow output, and the governed Unity Catalog volume. Core validation requires the current reconciled quality gate to be PASSED. Core failures fail the task. For manual GenAI and Lakeflow validation, set `validate_optional_paths=true` after running those paths. An invalid flag fails the notebook before it evaluates any checks. Results are in `retail_monitoring.validation_results_latest` and `validation_results_history`.

When the job supplies `stream_workflow_run_id`, notebook 07 requires readable, nonempty AvailableNow Bronze events, Silver order facts and Gold minute totals. It checks the latest invocation against its unique successful summary and the same microbatch rules used by notebook 06. A genuine no-op with zero reported writes may have no microbatches. Missing evidence for positive writes, duplicate batches, wrong checkpoints, failed batches and mismatched totals fail validation. Earlier successes cannot certify the current attempt. Standalone inspection without a workflow ID retains the Gold skip for an uninitialized stream.

## Databricks Free Edition Design

The project intentionally uses patterns suitable for the Free Edition implementation represented by these notebooks:

- Python / PySpark notebook sources
- Unity Catalog schemas, managed Delta tables, and a managed Volume
- serverless-oriented execution
- no dependency on DBFS root for streaming landing/checkpoint paths
- finite `AvailableNow` streaming runs
- no external API requirement for the generated dataset and local grounded-agent workflow

Free Edition design constraints checked in source (shared workspace occupancy and quotas require live verification; [official limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)):

- **Serverless only** — no custom clusters, no GPU, no job clusters in the DAB job or pipeline.
- **Max 5 concurrent job tasks per account** — the DAB job runs its eight tasks strictly sequentially (`depends_on` chaining), with `max_concurrent_runs: 1`.
- **1 active Lakeflow pipeline per pipeline type** — exactly one pipeline is defined (`retail_ai_realtime_pipeline`).
- **1 SQL warehouse, 2X-Small** — the standalone `sql/maintenance.sql` can be run manually on that warehouse (see below); the DAB job runs maintenance itself as its weekly final task, so nothing in the bundle provisions another warehouse.
- **No R / Scala, no provisioned model serving** — Python/PySpark only; ML models are logged and registered with MLflow, not served from a provisioned endpoint.

## Deploying with Declarative Automation Bundles (DAB)

The repo root contains a Declarative Automation Bundle — `databricks.yml` plus `resources/job.yml` and `resources/pipeline.yml` — so the notebooks can be deployed and run as a job instead of executed manually one by one. `08_DAB_DEPLOYMENT_GUIDE.py` explains the same deployment in notebook form; the bundle files at the repo root are the deployable source of truth.

The bundle deploys outside the Git folder, under `/Workspace/Users/<user>/.bundle/retail_ai_free_edition/<target>`, following the pattern used in `ChandraLKaikala/JohnSnowDatabricks`. The Git checkout itself stays clean.

### Prerequisites

- Databricks CLI installed and authenticated to the target workspace (`databricks auth login`, or a configured profile).
- A writable Unity Catalog catalog for the project tables. The bundle variable `target_catalog` defaults to `workspace`; override it with `--var="target_catalog=<your catalog>"` or by editing the default in `databricks.yml`. Never point it at the Marketplace catalog.

### Deploy and run (Free Edition target)

For an existing Workspace deployment, verify resource ownership and bindings before deployment, then review and approve the exact saved plan. Resource deployment and on-demand job execution require separate authorization. See the [deployment runbook](../docs/DATABRICKS_CI_CD.md).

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

Resources the approved, bound deployment updates:

| Resource | Name | Behaviour |
|---|---|---|
| Job | `retail_ai_e2e_job` | Sequential serverless job: `00_setup` → `01_bronze_ingestion` → `02_silver_gold_pipeline` → `03_data_quality_checks` → `04_ml_training` → `06_realtime_streaming` → `07_runtime_validation` → `09_maintenance`. `max_concurrent_runs: 1`; retries 1 (0 for the validation and maintenance tasks). The `free` target runs daily at 10 p.m. Central. The job has a one-hour deadline and each notebook has a task-specific deadline. |
| Lakeflow pipeline | `retail_ai_realtime_pipeline` | Serverless, **triggered-only** (`continuous: false`), from `06B_lakeflow_pipeline_source.py`, into catalog `${var.target_catalog}`, schema `retail_realtime`. |

`06B_lakeflow_pipeline_source.py` is not a task in `retail_ai_e2e_job` — it cannot run as a normal notebook. To iterate on the pipeline, edit the `06B` source, validate and review the saved plan, obtain deployment approval, and apply it to the existing bound pipeline. Obtain authorization and check shared pipeline capacity before an on-demand update.

Use `-t dev` instead of `-t free` for a development deployment; both targets use `mode: development` and the same `.bundle/` root path pattern.

## Continuous Integration (CI)

The [GitHub Actions workflow](../.github/workflows/static-checks.yml) runs notebook syntax and bundle contract tests for pull requests and pushes to `main`. The deployment job uses the `free` target to run authenticated bundle validation and apply the reviewed plan. Starting or deploying the existing Retail App additionally requires a manual dispatch with `deploy_app=true`. Dispatch the workflow on `main` for an explicit deployment. For automatic deployments on pushes to `main`, set `DATABRICKS_DEPLOY_ENABLED` to `true`. Both paths require passing tests and the two `databricks-free` environment secrets.

The [verified workflow run for commit `6be485b`](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/48465845730) passed validation and skipped deployment. See the [deployment runbook](../docs/DATABRICKS_CI_CD.md) for the GitHub environment setup, live resource IDs, and manual verification steps.

## Maintenance — Delta OPTIMIZE and VACUUM

AvailableNow finalization and interrupted-start recovery use the same per-invocation checks. Each reported batch must have a unique, nonnegative ID, the expected stream and checkpoint, a successful status and a nonnegative Bronze insert count. Contradictory metrics fail the attempt instead of inflating or hiding committed rows. An empty invocation still supports a no-op replay. Inspect the execution, summary and metrics together before retrying.

The runtime validator reads AvailableNow attempt timestamps with explicit UTC offsets. This keeps future-completion checks independent of the Python driver’s timezone. Validation and maintenance also check that the notebook summary starts no later than the stream attempt and ends within that attempt. A missing or contradictory summary timestamp cannot certify success. Scheduled retry IDs must fit a positive signed 64-bit integer.

Maintenance treats a checkpoint receipt as evidence only when its decoded path belongs to the configured incoming-orders directory. A same-named file elsewhere cannot satisfy the backlog gate. The generation file must match the 32 lowercase hexadecimal characters written by the stream exactly. Padding or extra content blocks acceptance. Maintenance lists the landing names again and rereads the terminal offset after the writer check. A change defers streaming maintenance even when the terminal commit number and modification time stay the same. Inspect inconsistent receipts without editing or deleting the checkpoint.

A stranded `RUNNING` stream receipt blocks streaming maintenance. For scheduled runs, only the same workflow’s latest unambiguous, successful retry on the same checkpoint generation can clear the block. Both invocations need distinct identities that are unique across workflows and checkpoint generations. Validation and maintenance check the complete workflow for missing start times before accepting a retry. A newer failure on a different checkpoint generation blocks an older success. A running receipt with a finish time or a row count requires investigation. The retry requires an ordered, completed time window and a nonnegative row count. Both runtime validation and retry clearance require exactly one matching `06_realtime_streaming` summary in `pipeline_runs` with status `SUCCEEDED` and the same committed row count as the execution receipt. Maintenance also compares the execution count to the validated metrics from that retry alone. A replay with no metrics qualifies only for a confirmed zero-row execution. Invalid metrics cannot certify zero rows. A missing, duplicate or conflicting summary cannot certify a retry or expose an older success in its place. An interactive run has no workflow identity. Keep maintenance deferred until an operator can independently establish that the session ended and reconcile its receipts. Age alone cannot establish that a writer stopped. See [interrupted interactive starts](#interrupted-interactive-starts) for the narrower case with neither a summary nor microbatch evidence.

The final job task performs maintenance after validation on Sundays in America/Chicago. It checks the AvailableNow checkpoint for a committed batch and uses `DESCRIBE DETAIL` to report Delta file counts and sizes before working. The task compacts tables with at least eight files and an average file size of at most 32 MiB. Streaming Gold maintenance additionally requires a recent checkpoint, no offset or landing backlog, and no unresolved failed microbatch. Only a distinct AvailableNow invocation that retries the same checkpoint and batch after the failure can resolve it. Missing, reversed or future retry times, duplicate receipts for a batch in either invocation, invalid batch IDs and missing or negative retry counts block that clearance. Maintenance checks for active attempts after scanning the landing inventory. This narrows the race window but cannot prevent another owner session from starting. Formatted landing files must have receipts in the committed source checkpoint, including files already landed when the previous stream stopped. The other owned tables can be maintained independently. VACUUM is skipped by default, even on the weekly run. Set `verified_consumer_retention=true` only on a controlled run after checking each reader, rollback window and pinned Delta version can recover within seven days and no conflicting writer is active. The flag records the operator's confirmation for that invocation. The notebook does not discover reader pins, check rollback requirements, or retain proof of that review. Compaction still runs when eligible. Raw landing files and Lakeflow checkpoints remain available for the separate Lakeflow consumer.

- Bronze: `retail_bronze.customers`, `orders`, `order_items`, `products`
- Silver: `retail_silver.fact_orders`, `dim_customers`
- Gold: `retail_gold.customer_360`, `product_kpis`, `data_quality_kpi`, `live_sales_minute`
- ML: `retail_ml.churn_predictions`

`sql/maintenance.sql` inspects ten nonstreaming tables using the `target_catalog` parameter on the existing SQL warehouse. It contains no executable OPTIMIZE or VACUUM statement. Use the maintenance notebook for a separately authorized mutation after reviewing writer, checkpoint, reader and retention evidence.

Use `maintenance_mode=inspect` for Delta file diagnostics without table writes. The notebook rejects unrecognized maintenance modes before reading checkpoints or attempting table maintenance. This mode skips checkpoint eligibility checks. Set `report_row_counts=true` to include exact row counts in an investigation. Each inspected table reports elapsed time.

**Warning: `VACUUM` is not undoable.** It permanently deletes unreferenced Delta data files, so time travel to versions older than the retention threshold is lost. The maintenance notebook deliberately uses `RETAIN 168 HOURS` (7 days) — never `RETAIN 0 HOURS` — and it must only be run when no job or stream is writing to the table being vacuumed. Read the header comment in `sql/maintenance.sql` before running it.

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

Registration and status polling must identify the same model name and version before any artifact load.

The verified dependency pins are MLflow Skinny 2.22.4 and Databricks SDK 0.174.0. The [December 10 run before the weekly-release change](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/838735261865275) automatically published churn v14 and segmentation v13. For the new workflow, inspect `retail_ml.verified_releases` and compare its model version and MLflow run with the prediction rows. An interrupted run can be retried using the existing release for that week. If training failed before committing a release, inspect candidate versions and run artifacts before retrying. A failed inference can be rerun without training again after a successful publication. To roll back, redeploy the previous reviewed commit and retain existing model versions and release manifests.

The current model monitoring snapshot reports matured outcomes only for its own model version and feature cutoff. Older matured outcomes remain available in the historical cohort table rather than being attributed to a newer, not-yet-observed scoring date.

The release and monitoring MERGEs name their target columns explicitly for serverless SQL compatibility. On December 10 the read-only warehouse fixtures exercised different 90- and 180-day cutoffs across a missing ingestion date, and distinguished active, inactive and unknown outcomes. Run `python tests/retail_temporal_smoke.py --warehouse-id <ID>` with the Databricks SDK to repeat these checks. The three-method demand comparison returned 21 evaluated days per product for 1,000 products. A read-only SQL check on December 10 found both inactivity labels at all three temporal cutoffs and 21 backtest days for each of 1,000 products. This check exercised the feature and forecasting SQL against existing Silver data.

### Databricks Genie

For the manual score-reader preparation tool, legacy seeding requires non-null join lineage and exactly one model run and scoring timestamp. A partially populated scoring ID or segment label is repaired only from reconciled legacy data; incomplete results block view setup. No manual preparation is part of the scheduled job. A partial snapshot is seedable only when existing non-null labels and generation IDs match the reconciled legacy snapshot.

The standalone **Retail AI Agent** uses curated Gold tables for sales, data
quality, and model anomaly reporting. Its versioned configuration, sample
questions, and example SQL are in
[`extensions/genie/retail_ai_space.json`](../extensions/genie/retail_ai_space.json).
Apply changes to the existing Genie space with the Genie API and verify its
configuration and a sample answer. The Flask app's rule-based chat is a separate
interface. Bundle file sync copies the JSON without updating the Genie space.

### Atomic scoring publication and recovery

Training and scoring verify one consistent committed curation marker before and after pinning feature inputs. A duplicate or incomplete marker stops scoring before it can publish a generation.

Pinned score readers validate the catalog identifier and require a nonnegative integer Delta version before creating temporary views. Invalid history fails closed; workspace validation is pending.

Training and evaluation verify the incumbent registry identity before loading its churn artifact for holdout comparison. Registration rechecks the curation publication before writing the weekly receipt. If the publication changed during registration or an insert-only merge returned another candidate, inspect the original training run and weekly receipt before retrying. Leave existing registrations and release records intact.

Before registration and before serving a release, the ML task verifies all three frequency labels and the monitoring fields used after publication. Held-out F1 and PR AUC must be in the unit interval. Both order baselines must be finite and nonnegative. Daily release selection also verifies the exact finished MLflow run and retains its UTC training date for the feature profile. An invalid current release can fall back only to a prior release passing the same checks.

After writing an existing active table, scoring requires the original physical table with an advanced Delta version. It checks the score and curation generations again after counting rows, before updating dependent views or monitoring samples. If that check fails, inspect the already committed table and the conflicting writer before retrying. These checks cannot lock independent sessions or undo a committed overwrite.

Every staged cluster must map to its exact label in the selected release. Daily scoring compares the customer ID and each staged activity feature with the pinned inputs. Older models without tenure must still produce null tenure. Models that use tenure must match the exact value for each customer.

Before loading a scoring release, the ML task records the existing `retail_ml.churn_predictions` Delta ID and version or its absence. The task refuses staging if the existing staging and active tables share a physical ID. Before publishing, it checks the active table again and stops on an unexpected creation, removal, replacement or version change. When the reviewed additive upgrade is needed, the same table must advance by one version. On a conflict, reconcile the latest active scores and wait for any other writer to finish before retrying the ML task. Never delete a score table or restore a prior version just to clear this check.

The ML task materializes bounded prediction batches in `retail_ml.score_staging`. It checks unique customer keys, exact eligible population, probabilities, segment labels and model lineage. A single Delta overwrite of the existing `retail_ml.churn_predictions` is the publish operation. The table retains its UC identifier and grants. Segment, anomaly and summary projections read this table and expose the same `scoring_run_id`. The app groups churn, segments and anomalies in one statement. Notebook reports pin a Delta version before executing multiple queries.

For an existing workspace, review whether reader preparation has already been completed. If migration is necessary, obtain approval before running `scripts/prepare_score_readers.py --warehouse-id <id>` with the Databricks SDK; it changes table metadata, views and SELECT grants. A malformed or partial warehouse SQL result halts reader preparation. The script reconciles the legacy segment labels, adds generation metadata to the existing score rows, prepares five `active_*` views and mirrors only the corresponding direct SELECT permissions. Keep existing physical derived tables as historical snapshots. Switch external readers of those legacy tables to the active views. Apply the tracked Genie configuration to the existing space after view preparation. A failed stage may be retried; until the validated Delta commit succeeds, readers continue to see the previous scores. The staging table keeps a single current candidate. Scoring pins its Delta UUID and version, reconciles that version, and rechecks both identifiers before and after destination preparation. A replacement staging table with the same version number cannot pass the second check. Publication reads the reconciled version. The summary must match the scoring run, model version, MLflow run, cutoff and reconciled customer count. Sampling, profiles and delayed labels use the pinned score or order versions. Keep a single authorized writer and do not overlap manual inference with the daily job. Metadata checks detect changes but cannot lock independent writers or prevent table replacement during a statement. A Delta table version can be read during the configured time-travel retention window.

`retail_ml.scoring_feature_profiles` stores p10, p50 and p90 for each input feature alongside release age, source age and fallback reason. An insert-only merge by scoring run preserves the first profile on write retry. A new notebook invocation issues a new generation. Existing profiles without tenure receive a nullable array column. Raw monitoring samples remain eligible for correction for one year after their 30-day label horizon closes. Keep the curated cohort metrics for longitudinal comparisons. Review samples past that window before deleting them. Keep any MLflow run or registered version referenced by a verified release, the active scores or monitored history. Review unreferenced failed registration attempts after 90 days and retain artifacts awaiting repair. The read-only inventory preserves model runs referenced by feature profiles and fails closed if either registry model exceeds its 500-version inventory budget. No automatic model version or raw sample deletion is enabled.

Release identity includes the ordered feature contract, transformation version, model/training settings and source coverage watermark. Each registration gets a bounded readiness check and at most one replacement for a failed version per training run. Pending versions are reused on retry. New releases compare complete artifact tree SHA-256 digests between the logged and registered model and check class probabilities. MLflow 2.22 adds a local registry metadata file when downloading a model version. The integrity check verifies that file against the requested name and version and compares every stored model artifact with its source. Weekly training remains the default. Drift-triggered training is deferred until multiple matured cohorts can calibrate its trigger without repeatedly retraining on the same synthetic shift.

On December 10, 2026 a bounded warehouse smoke test injected a failed overwrite in a disposable two-row Delta table. The old generation stayed visible. A successful retry exposed the new generation through all five projections while a reader pinned to the prior Delta version still saw the old rows. Run `python scripts/smoke_score_publication.py --warehouse-id <id>` to repeat. The smoke test requires complete inline warehouse readback. The Gold Explorer displays the current scoring-run ID, release version, source age and model monitoring together in one table widget, reading a single Delta snapshot. Independent non-ML dashboard tiles can refresh at different times.


### Bounded temporal evaluation

The receipt must be a single JSON object with unique keys, including its nested model identities.

Run the existing ML notebook with `run_mode=evaluate_only` and its pinned serverless environment to measure a new candidate without changing scores or the registered release. The training input uses the latest completed curation publication and pins a Delta version for orders and customers. It rechecks their physical Delta identities so table replacement cannot reuse a numeric version during pinning. Each of four chronological windows contains at most 4,000 customers. The evaluation freezes the prevalence/incumbent gate decision before measuring the final window, including unsuccessful candidates. The notebook returns the MLflow run ID and the artifact path `evaluation/report.json` containing sample sizes, cutoff dates, source versions, gate decision, final confusion counts, Brier score, and activity-cohort metrics. Cohorts with a single realized class include their size and prevalence. The production job keeps its verified weekly model when the promotion gate rejects a candidate. The notebook rejects invalid run modes before opening an MLflow experiment or preparing production work.

Run `python scripts/review_ml_retention.py --warehouse-id <id>` to review mature sample cohorts older than one year and failed registrations older than 90 days. The read-only inventory requires the entire mature cohort and a matching monitoring summary. It excludes model runs referenced by releases, scores, retained sample rows or monitoring history, and keeps pending artifacts out of the review list. The December 10 workspace inventory returned zero eligible cohorts and zero unreferenced failed registrations.

#### December 10, 2026 evaluation

The candidate was rejected. On the October 11 promotion window, its F1 was 0.3164 compared with 0.8870 for incumbent churn v15. Its average precision was 0.8794, just above the 0.8788 prevalence baseline and below the incumbent's 0.9028. Both candidate metrics fell more than the configured 0.02 below the incumbent. This was an evaluation-only invocation. [Databricks run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/1040365836910339)

Each of the August 12 training, September 11 validation, October 11 gate and November 10 final windows contained 4,000 synthetic customers. The candidate detected 655 of 3,501 positive final-window outcomes. It missed 2,846, with 96 false positives and 403 true negatives. Final precision was 0.8722, recall 0.1871, F1 0.3081, balanced accuracy 0.4974 and Brier score 0.2453. Customer activity cohorts showed why the aggregate precision alone is misleading.

| Orders in the preceding 90 days | Customers | Positive outcomes | Detected positives | F1 |
|---|---:|---:|---:|---:|
| None | 2,783 | 2,433 | 0 | 0.0000 |
| 1–3 | 1,216 | 1,067 | 654 | 0.7199 |
| More than 3 | 1 | 1 | 1 | Withheld for a single observed class |

These figures describe synthetic order inactivity. The frequent-order cohort had only one observation. The MLflow artifact records the exact input versions (orders 78 and customers 76), four cutoff dates, full gate and final metrics, and cohort sizes. [MLflow report under Artifacts → evaluation/report.json](https://dbc-11dcf304-ed66.cloud.databricks.com/ml/experiments/4216759642511647/runs/eac6bef8e5554eaf98d60d2c6b775b3c)

On the data-engineering path, isolated Spark/Delta fault tests recovered after Silver and Gold failures, removed the previous Gold key and preserved unique Bronze rows. A four-row streaming fixture accepted one row and quarantined three across two reasons, including a corrupt file. Its replay preserved the counts. In the live workspace, 7,500 shared unambiguous orders reconciled with zero differences. [Read-only maintenance verification](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/227058143224643)

The subsequent eight-task production job succeeded on the same deployment. The approved release reused churn v15 and segmentation v14 to score 10,000 distinct customers in generation `4042d5ac89004ce8be9320cd6e2e2d69`. The dashboard returned that same generation and zero days of source lag. All 1,000 monitored outcomes still awaited the full 30-day window. [Production run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/811838708955398/runs/748851279773939) · [GitHub deployment](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/48500559130)


### Churn evaluation protocol after the December 10 baseline

Churn candidates now use registration tenure known at the cutoff alongside the four trailing order features. The classifier uses natural class frequencies. Validation first prefers fitted candidates with true positives, true negatives and balanced accuracy above 0.5. Within each group the highest positive-class F1 wins, with ties going to the first candidate. If neither qualifies, the F1 winner still faces the unchanged independent gate. The fitted parameters and 0.5 threshold remain frozen. Both evaluation and rejection reports include the winning algorithm and its validation metrics. The selection policy is part of the training configuration digest. A policy change can trigger a fresh attempt after a rejection, while committed weekly releases remain immutable.

Training, registration and scoring require one normalized pair of probabilities per customer with class labels in order 0 and 1. Contradictory approval and rejection tags invalidate recovery evidence. Training and validation use negative signed customer hashes. The gate and final evaluation use positive or zero hashes split into disjoint groups by a second salted hash. On customer snapshot 76, all 4,000 sampled customers at each of the four original evaluation dates had negative hashes. The new final therefore covers customers unseen in that published evaluation, over the same calendar period. Fresh forward-time evidence still requires later observations.

Promotion also requires balanced accuracy above 0.5 and detections in both classes on the gate. The frozen candidate and incumbent are evaluated on the same final customers after the gate decision. The older serving models retain their fitted four-column input contract. These changes define a new experiment. The preceding reported numbers describe the earlier candidate.

The December 10 tenure-aware evaluation rejected the candidate. On the gate (2,385 customers), average precision was 0.87785 against prevalence 0.87966. At the fixed 0.5 decision threshold the model predicted inactivity for everyone. On the independent final cohort (2,466 customers), it detected all 2,188 positives and identified zero of the 278 negatives. Within the previously inactive cohort it detected 1,495 positives and missed all 199 negatives. Balanced accuracy was 0.5000 for the candidate and 0.4956 for incumbent v15 on the same final customers. These results provide no evidence of useful customer-level discrimination. The release retained v15. Reusing this observed cohort for tuning would invalidate its status as an untouched final test. [MLflow metrics and report](https://dbc-11dcf304-ed66.cloud.databricks.com/ml/experiments/4216759642511647/runs/6c9703b580944095903bde203d0b9dec)

#### Why the synthetic customer history carries little churn signal

Both order generators in `01_bronze_ingestion.py` select a customer uniformly from 10,000 IDs. Segment, tenure, and the customer's previous purchase frequency do not influence that draw. Under independent uniform assignments, the probability that a particular customer places no orders in a window with a fixed total of N orders is (1 − 1/10,000) raised to N. Changing N changes overall inactivity, while individual histories give no systematic advantage in ranking customers under this mechanism.

Run `python scripts/audit_churn_signal.py` to exercise this mechanism independently. The fixture assigns 16,000 historical orders and 1,600 future orders to 10,000 customers. With seed 20261210, ranking customers by historical activity produced ROC AUC 0.4933 under uniform assignment. Under a positive control with a persistent 16:1 difference in purchase propensity between equally sized groups, the identical estimator achieved 0.7140. Brier improvement versus the uniform baseline was −0.0045 and +0.0074 respectively. These controlled results explain the limitation and verify the evaluation can detect a planted signal. They do not establish performance on future workspace data. Production data, scoring and gate thresholds are unchanged.


Each score generation using a tenure-aware model records point-in-time `tenure_days` in the canonical predictions and its 10th, 50th and 90th percentiles in `scoring_feature_profiles`. Older profile rows retain null for the added percentile array. The four-feature incumbent records null tenure and null tenure percentiles because it did not use tenure. New release payloads label the incumbent's gate and final measurements separately as `incumbent_gate_metrics` and `incumbent_final_metrics`. Older immutable payloads retain `incumbent_test_metrics`; interpret that field against its original training implementation because the evaluation split changed across releases.

Checkpoint maintenance inspection rejects duplicate numeric log identities, negative source batch IDs, conflicting landing basenames and histories requiring more than 10,000 individual log reads. An uncertifiable checkpoint defers streaming maintenance rather than attempting to repair or reset it. Streaming maintenance requires one canonical terminal commit and its matching offset. Ineligible or unreadable streaming metadata does not interrupt maintenance of unrelated tables. An unfinished attempt or a checkpoint that changes during inspection defers the streaming table. This check is not a cross-consumer lock.

The isolated churn-signal audit checks that history and outcome counts describe the same complete synthetic cohort, and verifies the actual outcome volume matches the declared fixture design. Invalid cohorts cannot produce a misleading discrimination score.

Reviewed business-date quality checks now count missing, unparseable and future required registration, order, shipment and return dates as violations. Missing actual delivery remains valid for an undelivered shipment. The setup migration updates only the exact prior reviewed SQL expression; operator-customized expressions are not overwritten. Date-rule behavior has offline contract coverage and still requires serverless acceptance.

Failure samples are optional. When a diagnostic query fails, the quality report retains the rule status and violation count and logs the unavailable sample.

The daily quality-rule migration updates legacy SQL only when the rule ID, dataset, field, and previous SQL match the reviewed definition. Modified metadata needs explicit review.

For a short review of the pipeline and monitoring, see the [demo walkthrough](../docs/DEMO_WALKTHROUGH.md).

A weekly candidate rejected by the promotion gate records its gate metrics, rejection reason, incumbent comparison, cutoff and source versions in the MLflow artifact `evaluation/gate_rejection.json`. The rejection happens before final-cohort evaluation or model artifact registration. These diagnostic runs carry the tag `promotion_gate=rejected`. Only approved training runs carry a recoverable release key.

A finished production rejection for prevalence, two-class detection or incumbent regression with a previous release also records a separate `weekly_rejection` digest. This binds the UTC Monday, catalog, training configuration and exact previous receipt. Subsequent daily runs with that same scope verify and load the earlier release and score current features without repeating a rejected fit. Fallback diagnostics record reviewed reason codes and include the validated decision run ID for a weekly rejection. Unknown value errors report the selection or artifact-loading stage. Provider response text is excluded. A new week or changed scope permits a fresh attempt. Prior untagged runs do not certify a weekly decision. Missing training windows, invalid metrics, service or artifact failures and evaluation-only runs do not suppress a later retry. Conflicting, incomplete or incorrectly timed decision evidence stops automated recovery. Inspect MLflow before retrying. The rejection is never a new model release.

Canonical churn predictions record the curation publication ID and the pinned Delta versions of fact orders and customer dimensions used for daily scoring. Those versions can differ from the training inputs of a reused model. Before replacing the active generation, staging checks every row against that scoring receipt, the feature cutoff and both model versions. Older generations predate these nullable receipt fields.

Daily scoring validates the current weekly receipt inside release selection. A malformed or ambiguous current receipt can fall back to one prior week after verifying its receipt and loading its artifacts. When the current receipt and artifacts are valid, scoring does not depend on the health of the older receipt. An invalid fallback stops scoring before publication.

Interrupted model registration recovers only from one matching, finished training
run. Multiple candidates or incomplete inventory stop the weekly release and
leave prior model artifacts unchanged. Unambiguous artifact and training
failures can still use the verified earlier release through the existing fallback.

### Native date diagnostics

Run [check_date_boundaries.sql](../sql/check_date_boundaries.sql) in a UTC
Databricks SQL session to exercise invalid dates, leap days, missing evidence
and timezone crossings using only inline values. The statement raises on
any mismatch. Run [shipment_date_evidence.sql](../sql/shipment_date_evidence.sql)
with the deployed `target_catalog` to distinguish invalid source dates,
missing delivery evidence, on-time deliveries and late deliveries. Invalid
evidence takes precedence over missing optional values. This aggregate
diagnostic preserves the nullable Silver on-time flag and its existing schema.

### Issued demand forecasts

The daily writer keeps the active forecast and a managed Delta table named
`retail_ml.demand_forecast_issues`. The first retained snapshot for an origin
is inserted as a complete product cohort. Before replacing the active table,
the writer preserves the current dated snapshot. It also archives the
replacement after publication. A failed second write can be retried from
the active output before the next replacement. The two writes are separate
transactions. Keep the scheduled job as the sole writer. Do not mix products
from a later revision into an earlier issue or update forecasts with outcomes.

Tracking starts with the dated snapshot available at upgrade. It cannot
recover earlier overwritten issues or prove the pre-upgrade snapshot was
the first one. For prospective evaluation require issuance before the target
window and separately certified coverage through its end. Retain issues for
audit and outcome reconciliation. No automatic deletion is enabled.

## Interrupted interactive starts

Use `retail_stream_recovery.reconcile_interrupted_start` only for a manually started notebook 06 session that stopped before it recorded any metrics or summary. Notebook 06 prints its invocation and checkpoint generation before inserting a manual receipt. Keep that output with your incident record. Scheduled runs follow their existing retry path.

Older receipts may predate the `started_at` column. An undated receipt on this checkpoint blocks recovery unless it belongs to another scheduled workflow and is a uniquely identified success with a finish strictly before the interrupted session began. Its single successful summary must show an ordered time interval ending by that finish. The summary, execution and batch evidence must agree on the inserted row count. An undated attempt anywhere in the replay workflow still blocks recovery. No legacy start time is invented or backfilled.

1. Independently verify that the specific interactive session and its stream ended. Retain the session identifier, invocation, checkpoint generation, authoritative termination timestamp with UTC offset, and termination evidence in a restricted incident record. A later job, silence or receipt age alone provides no such proof. If termination cannot be established, stop.
2. Verify the latest scheduled AvailableNow invocation succeeded on the same checkpoint after termination. Its start must be the unique latest start in both the checkpoint and the scheduled workflow, including attempts on other generations. Use its invocation identifier from `retail_monitoring.stream_executions`, and verify the workflow against Jobs. Confirm no conflicting sessions or maintenance writers are active and exclude new writers through readback. These checks are operator responsibilities. A reference or flag cannot authenticate a session or acquire a lock.
3. In a serverless Python notebook with this bundle's module directory on the import path, preview using the actual reviewed values.

```python
from retail_stream_recovery import reconcile_interrupted_start

inputs = dict(catalog=catalog, generation=checkpoint_generation,
              interrupted=interactive_invocation_id, replay=scheduled_invocation_id,
              stopped_at=verified_termination_datetime, termination_reference=incident_id)
preview = reconcile_interrupted_start(spark, dbutils.fs, **inputs)
```

4. Match the preview to the incident record and store the exact preview there before approving any change. The incident ID is a non-secret identifier of 6–80 letters, digits, underscores or hyphens. If the checkpoint, execution, replay, summary or metric evidence is missing, ambiguous or inconsistent, leave maintenance deferred.
5. Only during that exclusive window, pass the separately reviewed preview back with `reviewed=preview, exclusive_window=True, apply=True` and the same inputs. Save the returned confirmation in the incident record. The only write conditionally changes the original `RUNNING` receipt to `ABANDONED` with the verified termination time. It leaves the row count unknown and preserves the replay, checkpoints, metrics and summaries. It grants no maintenance approval.
6. If acknowledgment or readback fails, inspect the exact invocation and generation in `stream_executions` before considering another review. A terminal receipt cannot be applied twice. Do not synthesize a completion or reset the checkpoint. Use maintenance inspection to check the independent backlog, file and retention safeguards.

Curation begins with a conditional update against the full predecessor marker: generation, status, versions and sorted batch membership. Notebook and helper entry points share the 1,000-batch cap. Generation and transformation IDs are canonical tokens; a new invocation cannot reuse its predecessor generation.

Model registration uses the reviewed per-model artifact path and requires a canonical positive registry version within the signed 64-bit range. Recovery rejects malformed pagination tokens and stops polling if the observed version belongs to a different training run. Daily scoring rejects unsafe run IDs and registries with an invalid version before loading the existing artifacts.

The normal scoring task observes any existing active score generation before writing staging, including first-stage creation. It rechecks curation membership and the active destination after checking staging and before the single final SQL write. These checks detect observed rotations; the bound job’s single-writer policy remains required.

The forecast archive rechecks the physical Delta ID and generation before copying an issue. Both forecast publication and archival require actual integer counts; archival also rejects nonfinite unit forecasts.
