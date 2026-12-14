# Retail AI full repository audit — December 14, 2026

## Decision and evidence boundary

**Repository corrections are ready for review; deployment acceptance is BLOCKED.** All 109 baseline tracked files, 17,089 physical text lines and 127 notebook cells were read and accounted for. This is 100% baseline source coverage, not 100% execution coverage or a guarantee of zero defects. No binary files exist in the baseline. Twelve confirmed issues were safely corrected; two confirmed contract gaps require an approved historical migration. Severity totals: P0 0, P1 5, P2 7, P3 2.

- Repository: `ChandraLKaikala/retail-ai-free-edition`; default branch `main`.
- Reviewed baseline: `81aa33572209a1119f5e50853b2259682cdba29a`, fetched clean from the latest default branch available at audit start.
- Review branch: `audit/2026-12-14-retail-ai`; correction commit: `5c10768f5b9c170ffa8e179d011611b39c2a79c7`.
- [Coverage ledger](AUDIT_COVERAGE.csv) records every baseline file; added files have a separate [review receipt](docs/audit/2026-12-14/ADDED_FILE_REVIEW.csv). [Notebook cell receipt](docs/audit/2026-12-14/NOTEBOOK_CELL_REVIEW.csv) records exact cell ranges. [Source digests](docs/audit/2026-12-14/tested-source-digests.json) identify the tested implementation.
- Main final suite: **328 passed, 0 failed, 0 skipped**, plus 37 passed pytest subtests. Separate release helpers: 60 passed. Separate generated Delta-RS acceptance: 4 passed. Combined final scope: **392 test cases**, with the 37 pytest subtests reported separately.
- Native Databricks execution, live data counts, model artifacts, warehouse/App permissions, dashboard sharing, checkpoint contents and resource binding readback were not verified. The connector is disabled by the workspace administrator and CLI credentials are unavailable. The actual Retail CLI validation attempt exited 1 at authentication. Prior documentation is historical evidence only.

## What, why and how

Retail AI demonstrates a synthetic retail lakehouse: deterministic source records become typed facts and business aggregates, quality checks publish a reconciled candidate, bounded ML trains and scores customers, and two independent triggered stream implementations update minute summaries. It supports portfolio demonstrations of ingestion, recovery, finance definitions, model lineage and governed consumption. It is not an accounting system with an approved decimal contract, an always-running stream, or a validated real-customer prediction product.

| Component | Inputs → outputs | Purpose and implementation | Failure/recovery boundary |
| --- | --- | --- | --- |
| `00_setup.py` | Selected catalog → nine Retail schemas, quality metadata, run history, managed Volume | Initializes shared contracts without replacing run history; adds reviewed rules and migrates only exact prior SQL | Required timezone or Volume failure now stops setup; retry preserves existing objects |
| `01_bronze_ingestion.py` | Seed 42 and fixed 2026-09-21 anchor; explicit/job UTC date → 15 Bronze datasets, manifest/date coverage inputs | Initial generated history totals 326,308 records; daily profile adds 30 orders/items/payments each. Stable date IDs and receipts support at most 7-date catch-up per run | Fresh initialization/adoption validates all 15 inputs. Existing completed history is not overwritten. Retry exact date; investigate partial/ambiguous receipts |
| `02_silver_gold_pipeline.py` | Verified Bronze cohort/affected keys → 11 Silver definitions and 10 core Gold marts | Typed dimensions/facts, null-safe key merges, separately aggregated refunds/reviews, old/new affected keys for revised groups | Publication transitions TRANSFORMING→VERIFYING; failed candidates replay affected batches. Cooperative single writer required |
| `03_data_quality_checks.py` | 40 reviewed rules + Bronze inputs → latest/history results, diagnostics, quality KPI, CURATED/PUBLISHED receipts | Exact executable-SQL allowlist; finite thresholds; valid severity; empty inputs and rule errors block. Diagnostics store capped counts | Preserve failures; repair source or approved metadata and rerun. Invalid receipt cannot be promoted |
| `04_ml_training.py` | Published and version-pinned orders/customers → weekly release, daily canonical scores, derived views, forecast and monitoring | Compare LogisticRegression with bounded RandomForest for future 30-day order inactivity. Separate KMeans and IsolationForest workloads; bounded forecast baselines | Recover only unique finished candidate; verify artifacts and registry identity. One Delta score overwrite publishes; prior release fallback records actual lineage |
| `06_realtime_streaming.py` | Quality-approved generated daily JSON files → append-only event Bronze, current-order Silver, minute/channel Gold | AvailableNow drains finite input. Stable checkpoint, conflict rejection, deterministic latest event order, idempotent MERGEs and terminal invocation receipts | Retry same checkpoint/input. Partial table writes replay. Uncertain acknowledgements retain recovery evidence |
| `06B_lakeflow_pipeline_source.py` | Same Volume landing files → retained Bronze/Silver event history + minute materialized view | Optional Auto Loader/expectations path using `pyspark.pipelines`; canonical latest-order metrics shared with AvailableNow | On-demand update only. Preserve managed state. Native dual-path parity remains blocked |
| `07_runtime_validation.py` | Serving tables, exact receipts, quality and model lineage → latest/history acceptance rows | Checks identity sets, duplicate keys, required dates, prediction outputs, forecasts and current stream attempt; optional 63-case agent evidence | Any core failure fails task. No claim that syntax or CI success establishes runtime success |
| `09_maintenance.py`, `sql/maintenance.sql` | Owned table metadata/checkpoint evidence → diagnostics; optional compaction | 11 notebook-owned targets; ten nonstreaming SQL inspection targets. Sunday compaction only if ≥ 8 files and average ≤ 32 MiB | VACUUM 168h is opt-in after operator retention review. No deletion/maintenance executed in this audit |
| `05_genai_agent.py` | Bounded synthetic documents, reviewed guides and curated metrics → deterministic routed responses/evaluation | Five specialist routes and reviewed tools; lexical chunk retrieval and 63 authored cases. No language model generation | Failed/changed-generation evidence cannot certify optional acceptance. Manual evaluation only, outside daily workflow |
| `AGENT_CHAT.py`, `RESULTS_DASHBOARD.py` | Curated data and pinned scoring views → bounded notebook answers/results | Explicit input/query contracts; before/after curation checks and materialized display; correct fallback labels | Pending/changing publication is unavailable. Separate cells can show different completed generations |
| Flask App | Service-principal SQL access → predefined metrics/chat UI | Exact SQL allowlist, catalog validation, bounded rows/bytes/polling, three query slots, 15s shared service-identity cache, safe text rendering | Partial results do not become successful cache entries; current live grants/auth remain unverified |
| AI/BI draft and Genie | Curated tables and existing score views → external consumption assets | Six dashboard datasets, eight widgets including header; Genie has sample questions/instructions/example SQL. These are independently managed workspace assets | Bundle excludes dashboard definition; JSON sync does not update Genie. Actual sharing, source match and benchmark answers require read-only live review |
| Release engineering | Immutable source, target overrides and saved plan → bound job/pipeline source | Eight sequential tasks, concurrency 1, protected resource checks, pinned actions/CLI/scanners, opt-in App deployment | No deployment, resource create/delete, schedule or permission change performed |

The nine helper modules hold publication, quality, score, stream-policy, stream-metric, forecast, scenario, agent-evidence and reviewed-guide contracts. Their full files and all maintenance/recovery scripts were included. `prepare_score_readers.py` mutates views and grants and therefore was inspected only. `smoke_score_publication.py` creates/drops its own fixtures and was not run against the workspace. Local Delta-RS acceptance uses generated temporary data instead.

### Dataset grain and lineage

The 15 initial Bronze datasets are categories, suppliers, stores, products, customers, orders, order_items, payments, shipments, inventory_events, returns, clickstream_events, support_tickets, product_reviews and knowledge_documents. They are synthetic source-shaped records; generated names/emails are not real customers.

Silver defines `dim_date`, `dim_customers`, `dim_products`, `dim_stores`, `dim_suppliers`, `fact_orders`, `fact_order_items`, `fact_payments`, `fact_shipments`, `fact_returns` and `fact_inventory_daily_movement`. Their primary grains follow source IDs, except date-day and inventory-day/product/warehouse aggregation. Gold core marts are daily_sales_summary(date/channel), customer_kpis(customer), customer_lifetime_value(customer), customer_360(customer), product_kpis(product), store_performance(store), supplier_performance(supplier), inventory_health(product/warehouse), support_operations(category/priority/status) and executive_kpi(single snapshot). Operational, ML, stream and quality outputs are additional objects; these 21 batch definitions are not a total live table count.

```mermaid
flowchart TD
    Bronze["15 synthetic Bronze inputs"] --> Curate["11 Silver and 10 core Gold definitions"]
    Curate --> Gate["Quality and publication marker"]
    Gate --> ML["Pinned inputs, releases and daily scores"]
    Gate --> Read["Curated consumers"]
    Gate --> Files["Stable daily JSON landing"]
    Files --> AN["AvailableNow retained state"]
    Files --> SDP["Optional Lakeflow retained state"]
    AN --> Compare["Closed-interval parity checks"]
    SDP --> Compare
    ML --> Read
```

The curation marker records revision, candidate membership and publication identity; it does not store each table's Delta version. ML scoring/forecast receipts pin their own versions. Multi-table curation is a cooperative protocol over mutable tables, not a distributed atomic transaction. The configured single job concurrency reduces overlap but does not lock manual writers. See [Delta concurrency documentation](https://docs.delta.io/concurrency-control/). Native stale-writer/concurrent-reader behavior is a verification blocker, not an inferred passing result.

### Metric and ML assessment

Batch net revenue excludes tax, zeros cancelled orders and subtracts approved refunds; recognized order counts exclude cancellations. Product revenue aggregates sales, reviews and refunds separately to avoid join multiplication. Three-year CLV is a historical run-rate projection with a 30-day denominator floor, not a validated lifetime forecast. Recency risk is a deterministic label. The App product metric now says net revenue. Monetary storage remains DOUBLE, and streaming cancellation accounting remains inconsistent with batch; both are explicit migration blockers below.

The churn target is future 30-day absence of order placement. Features use cutoff-available order counts, active days, recency and tenure; later status/refund changes are excluded. Four temporal cutoffs use data-watermark offsets 120/90/60/30 days. Training/validation share a customer-hash cohort at different times; gate/final use separate hash groups. Consequently this is not four wholly entity-disjoint samples. The fitted preprocessing is part of the model pipeline. Weekly promotion compares the candidate and incumbent on the same gate and reports a subsequent final window after fixing the decision. Synthetic uniform customer assignment carries little systematic individual discrimination; no new model accuracy or business benefit is claimed. [scikit-learn leakage guidance](https://scikit-learn.org/stable/common_pitfalls.html) supports fitting preprocessing without holdout leakage.

Model references include registry version, MLflow run and artifact digest. Daily scoring uses a bounded staging table, exact population/lineage checks and one canonical Delta publish. Monitoring preserves sampled predictions, delayed labels and feature quantiles. Forecast inputs require 84 covered dates; three baseline methods are selected on 21 rolling evaluation days, then evaluated on a separate 7-day holdout. Empty-demand WAPE stays null. Actual runtime package versions and registry load behavior remain blocked.

### Streaming, resources and governance

Both paths preserve the existing event/offset identities. Identical event-ID replay is deduplicated for sales; conflicting payloads fail. Latest state is ordered by event_time then event_id, including equal-time revisions and moved minute/channel groups. The Lakeflow path retains event history while its materialized query resolves current state. No unbounded streaming aggregation state is introduced, but retained Delta/event/manifest history grows and must be measured before approved retention work. Current code caps landed recovery dates, input files, driver metadata and model samples. There are no measured execution plans or job-duration improvements in this audit.

[Official Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) allow five concurrent job tasks/account, one active pipeline/type, one 2X-small warehouse and up to three Apps with 24-hour stop behavior, subject to fair use. The source uses sequential tasks and no paid/GPU infrastructure. Retail's optional pipeline competes for the shared pipeline allowance; repository concurrency groups cannot coordinate other repositories. [GitHub concurrency scope](https://docs.github.com/en/enterprise-cloud%40latest/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency) and current workspace inventory must be considered together. AvailableNow is finite triggered processing, per [Databricks serverless streaming](https://docs.databricks.com/aws/en/compute/serverless/streaming).

Source catalog defaults and Retail-prefixed schemas, model names, paths and bundle root are separate from the other projects. The default dev target uses `retail_demo_dev` and a paused job; the active free target keeps `workspace` and UNPAUSED. Explicit override/manual-notebook access and effective Unity Catalog permissions remain operator responsibilities and live blockers. No cross-project objects were touched.

Gitleaks 8.30.1 reported zero findings in all reachable Git refs and checkout at its recorded scan time. Hash-locked App 20 dependencies, identical Delta 6 dependencies and shared audit environment 45 packages had no reported advisory matches. Two direct runtime pins also had none; this does not scan the unknown complete managed runtime. All commands/scopes are in [root receipts](docs/audit/2026-12-14/root-receipts.json). No values from secrets were printed. Source review found bounded SQL allowlists and safe frontend text rendering; App/dashboards' actual service identity, sharing and least privilege are BLOCKED. [App authorization](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/auth) distinguishes service-principal access from per-user authorization.

## Confirmed findings

Every finding below refers to the exact baseline commit. The correction commit is recorded above. `CORRECTED_LOCAL_PASS` means source corrected and applicable local evidence passed; native deployment verification is still required. A missing native test is not converted into a defect or a pass.

### RET-SETUP-001 — P1 — Required Volume failure reported as successful setup

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/00_setup.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/00_setup.py#L126-L129), lines 126-129; notebook cell 5.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | CREATE VOLUME exceptions were printed and execution continued to SETUP COMPLETE. |
| Evidence | Generated PermissionError is swallowed at baseline; regression-before.log records missing expected exception. |
| Root cause | Mandatory storage initialization was handled as optional. |
| Technical impact | Job could advance without required landing/checkpoint storage and print backend error details. |
| Business impact | Misleading initialization success and delayed failure diagnosis. |
| Correction/proposal | Raise a sanitized RuntimeError and require runtime validation before readiness claims. |
| Regression test | test_audit_validation_guards.py::test_setup_fails_when_required_volume_cannot_be_created |
| Deployment implications | No resource/schema rename; deployment approval and native permission-denial test required. |
| Rollback implications | Source rollback reopens misleading success path; preserve existing Volume and all data. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-DQ-001 — P1 — Unknown severity could escape blocking quality categories

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/retail_quality_policy.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/retail_quality_policy.py#L146-L150), lines 146-150; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Only rule SQL identity was authorized; severity was not validated. |
| Evidence | Six invalid severity fixtures pass the baseline authorization check; daily engine blocks only recognized critical/error failure categories. |
| Root cause | Operator-configurable severity lacked an enum contract. |
| Technical impact | A failed rule with a typo could avoid the intended quality gate. |
| Business impact | Unreliable published-data acceptance. |
| Correction/proposal | Require exact critical/error/warning/informational names, preserving valid operator choices. |
| Regression test | test_audit_validation_guards.py severity fixtures; existing quality gate tests |
| Deployment implications | Existing invalid metadata now fails closed and needs operator review; no metadata rewrite included. |
| Rollback implications | Revert code only after assessing gate risk; do not disable checks or overwrite operator settings. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-INGEST-001 — P1 — Incomplete ingestion statuses omitted from runtime acceptance

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py#L45-L45), lines 45-45; notebook cell 4.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | The manifest query checked BRONZE_WRITTEN and TRANSFORMED only. |
| Evidence | SQLite execution with CURATED, STARTED, BRONZE_WRITTEN, TRANSFORMED, UNKNOWN and null returns 2 before, 5 after. |
| Root cause | Positive selection of two unfinished states missed other nonfinal states. |
| Technical impact | Interrupted or malformed receipts could escape this acceptance check. |
| Business impact | Incomplete runs could appear acceptable. |
| Correction/proposal | Count every null or non-CURATED receipt. |
| Regression test | test_audit_validation_guards.py::test_runtime_validation_counts_every_unfinished_or_unknown_receipt |
| Deployment implications | No manifest mutations; old incomplete receipts may correctly fail the next validation and require investigation. |
| Rollback implications | Code rollback does not repair receipts and hides unfinished states again. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-CURATE-001 — P2 — Expanded product ingestion left supplier counts stale

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py#L87-L88), lines 87-88; notebook cell 3.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Incremental publish skipped supplier_performance although expanded batches add products. |
| Evidence | Extracted real publish function emits no supplier MERGE before; emits one for expanded batches after and none for normal daily batches. |
| Root cause | Incremental target allowlist omitted the affected supplier aggregate. |
| Technical impact | Supplier product_count diverged from curated products. |
| Business impact | Supplier portfolio totals understated added synthetic products. |
| Correction/proposal | Refresh supplier aggregate for explicit expanded batches using existing merge/schema checks. |
| Regression test | test_audit_validation_guards.py::test_supplier_aggregate_refreshes_when_expanded_products_are_ingested |
| Deployment implications | Expanded profile is restricted to isolated retail_demo_* catalogs. Reconcile the same already-curated expanded batch explicitly to repair prior outputs; no global revision/schema change. |
| Rollback implications | Revert source if necessary; keep source rows and use an approved same-batch reconciliation after corrective code. No table restore automatically. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-READ-001 — P1 — Manual readers bypassed curation publication state

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/AGENT_CHAT.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/AGENT_CHAT.py#L349-L406), lines 349-406; notebook cell 2.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Notebook chat and RESULTS_DASHBOARD queried mutable serving tables without before/after curation-marker checks. |
| Evidence | Source trace plus missing helper failures at baseline. New marker fixtures reject pending, missing and changed publications; real local Spark proves display frame remains materialized after source view changes. |
| Root cause | Manual consumption paths did not reuse the publication contract. |
| Technical impact | Partial or overlapping curation could be displayed as current data. |
| Business impact | Unreliable demonstrations and operational decisions. |
| Correction/proposal | Fence curated chat reads; materialize dashboard results under matching publication markers; cap each result at 1000 rows and bound the interaction log. Sanitize dashboard diagnostics. |
| Regression test | test_audit_reader_publication.py; test_retail_agent_evidence.py new guards; test_audit_spark_transformations.py::test_published_frame_is_materialized_before_source_changes |
| Deployment implications | Cooperative-writer protocol remains required; native concurrency must be checked. Separate cells can represent different complete generations. No checkpoint or table changes. |
| Rollback implications | Reverting removes the reader gate; keep affected consumers unavailable while upstream publication is incomplete. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-ML-001 — P2 — Model labels used newest weekly receipt rather than active fallback

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/AGENT_CHAT.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/AGENT_CHAT.py#L200-L206), lines 200-206; notebook cell 2.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | The summary selected the most recent release payload independent of pinned prediction lineage. |
| Evidence | SQLite query fixture pins older LogisticRegression scores while newest release is RandomForest; baseline labels newest, corrected query selects older and refuses mixed scoring identities. |
| Root cause | Receipt ordering was confused with the model actually loaded for scoring. |
| Technical impact | Algorithm/version presentation could disagree with predictions. |
| Business impact | Misleading ML evaluation and interview evidence. |
| Correction/proposal | Join release payload versions and run ID to the single pinned scoring identity; reject ambiguous matching receipts. |
| Regression test | test_audit_reader_publication.py::test_model_summary_labels_follow_pinned_fallback_scores |
| Deployment implications | Read-only query change; no models, aliases or release rows modified. |
| Rollback implications | Revert reader source only; actual model artifacts and score history remain intact. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-BI-001 — P2 — Thirty-day dashboard included31 dates and future rows

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/RESULTS_DASHBOARD.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/RESULTS_DASHBOARD.py#L58-L59), lines 58-59; notebook cell 6.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Sales filtered only dates at or after today minus 30. |
| Evidence | SQLite actual query fixture includes T-30 and future dates at baseline; corrected result contains T and T-29 only. |
| Root cause | Inclusive lower bound was off by one and upper bound absent. |
| Technical impact | The stated reporting interval was incorrect. |
| Business impact | Sales comparisons could include unintended periods. |
| Correction/proposal | Use inclusive today-minus 29 through today in the existing UTC session. |
| Regression test | test_audit_validation_guards.py::test_results_dashboard_uses_exact_thirty_calendar_days |
| Deployment implications | Display-only; no historical sales changes. |
| Rollback implications | Revert source only; no data rollback needed. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-APP-001 — P3 — Refund-aware product revenue mislabeled gross sales

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [extensions/app/app.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/extensions/app/app.py#L342-L344), lines 342-344; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | App aliased product_kpis.total_revenue as gross_sales. |
| Evidence | Product Gold subtracts approved refunds; generated app SQL fixture returns8.75 net and1.25 refunds. |
| Root cause | Presentation alias did not match the Gold metric definition. |
| Technical impact | Wrong output-column meaning. |
| Business impact | Users could confuse net receipts and gross sales. |
| Correction/proposal | Rename response column and ordering alias net_revenue. |
| Regression test | test_audit_validation_guards.py::test_app_product_revenue_is_labeled_net_of_refunds |
| Deployment implications | App deployment is separately approved/opt-in. Underlying table schema and grants unchanged. |
| Rollback implications | Source rollback changes only presentation label, not stored amounts. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-STREAM-001 — P2 — Parity query accepted an unclosed future interval

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [sql/check_realtime_parity.sql](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/sql/check_realtime_parity.sql#L13-L13), lines 13-13; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Bounds checked positive duration and maximum 24h but no current-time upper bound. |
| Evidence | Existing parity fixture with execution time01:00 and end02:00 is rejected only after correction. |
| Root cause | Closed interval requirement was documented but unenforced. |
| Technical impact | MATCH could certify a period whose later events had not arrived. |
| Business impact | Premature parity assurance. |
| Correction/proposal | Require exclusive end no later than current_timestamp. |
| Regression test | test_realtime_parity_query.py |
| Deployment implications | Read-only SQL; no stream, offset, checkpoint or sink changes. |
| Rollback implications | Revert SQL only; use a manually verified closed interval. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-CI-001 — P2 — Release contract omitted retry delay and explicit optimization policy

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [.github/databricks_release_check.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/.github/databricks_release_check.py#L212-L218), lines 212-218; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Check compared retries/timeouts but ignored min_retry_interval_millis and configured disable_auto_optimization. |
| Evidence | Root reproduction accepts86,400,000ms drift before;33 helper tests pass after, including omitted default, malformed values and plan/live drift. |
| Root cause | Execution-contract comparison omitted two Jobs fields. |
| Technical impact | Material retry timing/policy changes could pass release verification. |
| Business impact | Unanticipated duration/quota behavior. |
| Correction/proposal | Compare retry interval with API zero default and any explicit optimization policy with boolean typing. |
| Regression test | .github/test_databricks_release_check.py; root-receipts.json |
| Deployment implications | Guard-only; no live execution policy or schedule changed. Validate expected/live fields before deployment. |
| Rollback implications | Revert helper source; do not change job settings merely to satisfy the guard. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-DOC-001 — P1 — Guide instructed deployment before binding existing resources

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/08_DAB_DEPLOYMENT_GUIDE.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/08_DAB_DEPLOYMENT_GUIDE.py#L12-L29), lines 12-29; notebook cell 3.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Quick start deployed and ran immediately; binding was recommended after deployment/generation. |
| Evidence | Baseline guide lines 13-28 conflicts with current binding runbook and official bundle adoption ordering. |
| Root cause | Outdated quick-start instructions lacked adoption safeguards. |
| Technical impact | Following the sequence could create duplicate resources. |
| Business impact | Could disturb the shared Free Edition workspace and portfolio bindings. |
| Correction/proposal | Require identity/binding verification, predeployment adoption, saved-plan review and explicit deployment/run authorization. |
| Regression test | Source/runbook cross-check; existing binding guard tests; no live deployment executed |
| Deployment implications | Documentation only; protected resource IDs and resource YAML unchanged. |
| Rollback implications | Restore prior prose only if necessary, while retaining bind-before-deploy operational rule. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-DOC-002 — P3 — Architecture and operational documentation contradicted current source

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [docs/DATABRICKS_CI_CD.md](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/docs/DATABRICKS_CI_CD.md#L7-L9), lines 7-9; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Docs claimed automatic App deployment, cached agent evaluations, job-triggered Lakeflow, and input Delta versions in the curation marker; diagram placed unrelated paths in sequence. |
| Evidence | Workflow opt-in default false, agent executes each invocation, job has 8 notebook tasks with no pipeline task, marker fields lack Delta version columns. |
| Root cause | Operational changes left stale explanatory text. |
| Technical impact | Readers could choose wrong deployment or verification steps. |
| Business impact | Misleading portfolio presentation and recovery expectations. |
| Correction/proposal | Correct CI guide, data dictionary, notebook guide, source-vs-runtime boundary, helper count and lineage diagram; preserve historical observations as unverified history. |
| Regression test | Full source/doc review and local relative-link validation |
| Deployment implications | Documentation-only; independent workspace assets not changed. |
| Rollback implications | Revert documentation hunks only; no data restoration. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-MONEY-001 — P2 — Stored monetary contract uses binary DOUBLE

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py#L212-L219), lines 212-219; notebook cell 9.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Batch Silver casts money to double; stream schemas also declare DOUBLE. |
| Evidence | Source types verified; generated representation probe 0.1+0.2 gives 0.30000000000000004 versus Decimal 0.30. No live cent-level error is claimed. |
| Root cause | Historical schema predates exact decimal financial contract. |
| Technical impact | Exact decimal representation is not guaranteed; rounding only at outputs does not replace an exact storage contract. |
| Business impact | Accounting-grade precision acceptance is unmet. |
| Correction/proposal | Propose DECIMAL precision from observed bounds, explicit rounding and overflow rules, staged historical reconciliation and reader/schema migration; obtain approval first. |
| Regression test | migration-evidence.json; future native Decimal migration/rounding/overflow regression suite |
| Deployment implications | BLOCKED_MIGRATION: changing persisted schemas and both sink contracts requires approved native rehearsal and historical reconciliation. |
| Rollback implications | Keep original physical tables/versions and reader definitions; do not narrow types or reset checkpoints. Approve explicit rollback before migration. |
| Final verification status | BLOCKED_MIGRATION |

### RET-STREAM-002 — P2 — Streaming cancellation accounting differs from batch Gold

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Source:** [RetailAI_EndToEnd_Lakehouse/retail_realtime_sales.py](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/81aa33572209a1119f5e50853b2259682cdba29a/RetailAI_EndToEnd_Lakehouse/retail_realtime_sales.py#L13-L22), lines 13-22; notebook cell not applicable.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Shared stream helper subtracts discounts and counts current cancelled states; batch net_revenue zeros Cancelled and recognized-order count excludes them. |
| Evidence | Actual shared SQL fixture returns 40 revenue for Completed 30-3 plus Cancelled 15-2; batch-aligned cancellation result is 27. Existing managed-state test intentionally preserves current 40 output. |
| Root cause | Stream retained-state metric contract was not aligned with batch recognized sales. |
| Technical impact | Both streams can match each other while cancellation-aware revenue is wrong. |
| Business impact | Sales overstatement if cancelled source events are admitted. |
| Correction/proposal | Propose status-aware shared net calculation and recognized-order aggregates, with approved historical sink reconciliation and native dual-path parity. Standard generator currently emits Completed only. |
| Regression test | migration-evidence.json; existing test_managed_realtime_state.py; future cancellation/revision native fixture |
| Deployment implications | BLOCKED_MIGRATION: inspect retained states and reconcile affected Silver/Gold and managed materialized view; preserve checkpoints and raw events. |
| Rollback implications | Retain baseline metric definition and snapshot evidence; version old/new semantics separately until approved consumer switch. Never reset offsets. |
| Final verification status | BLOCKED_MIGRATION |

## Blockers, suspected defects and optional work

No unverified suspicion is included in the confirmed 14 findings. The following questions require native evidence: current job/pipeline/resource bindings; existing checkpoint and table schema history; repeated full notebook order under the pinned environment; native concurrency and lost-acknowledgement behavior; multi-table dashboard/Genie read consistency; current deployed source SHA; model artifacts and predictions; effective grants/sharing; actual quota, memory, query-plan and latency measurements. These remain BLOCKED, including source-vs-workspace discrepancies that cannot currently be observed.

The exact-money migration and cancellation-aware stream correction are required unresolved contract work, subject to approval and native reconciliation. Separately, optional enhancements are limited to measured needs: a durable source landing inventory if metadata scans prove costly, consumer snapshot views if native consistency tests require them, and drift-triggered retraining only after enough matured synthetic/approved data supports useful thresholds. No new framework, model family, paid service or live permission change was introduced.

See [validation](VALIDATION_REPORT.md), [deployment safety](DEPLOYMENT_SAFETY_CHECKLIST.md), [rollback](ROLLBACK_PLAN.md), [remediation](REMEDIATION_REPORT.md) and [acceptance](FINAL_ACCEPTANCE_REPORT.md). The source review was distributed: the primary Retail reviewer read the non-CI files, and the root reviewer independently read 16 CI files. A separate second-pass reviewer is assigned to the correction commit; its final receipt will be recorded independently and is not assumed from this primary report.
