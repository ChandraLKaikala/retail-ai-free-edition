# Retail AI full repository audit — December 14, 2026

## Focused finite-evidence correction after PR203 preparation

At `02f0c6bd8947ec8e283f8402f377eb8cced9d668`, **RET-EVIDENCE-001** was independently reproduced: Python JSON accepted `NaN`/`Infinity` and overflow such as `1e999`, while canonical serializers could persist these nonfinite values in otherwise accepted nested candidate comparison evidence. A fake-storage materialization completed four writes. Weekly/model release metrics and checkpoint metadata had the same acceptance gap. No native incident is inferred.

The smallest correction adds whole-value finite JSON validation at existing acceptance boundaries; no new migration framework or operator workflow was introduced. Exact baseline function/cell locations, root cause, impact, rollback implications and current source hashes are recorded in [findings.json](docs/audit/2026-12-14/findings.json) and [the existing validation receipt](docs/audit/2026-12-14/issue-reconciliation-validation.json#nonfinite_evidence_scope). The new 32-case baseline has 30 expected failures and two finite controls; 125 distinct affected cases pass after correction. Root independently verified the reproduction and reviewed the change.

Current totals are **26 confirmed findings, 24 direct source corrections and two native migration candidates**. Finite serialization bytes/digests remain identical; changed module source digests require fresh native historical dry-runs. Current coverage accounts for the existing source plus the added test and two preserved JUnit artifacts. Exact final coverage hashes and enclosing feature commit are bound externally. The historical audit sections below retain their original commit-specific inventories and validation scope.

**Final focused delta from merged main `757b866e65df9e64299f9f97f65af82d45228bba`:** the existing growth reviewer now includes the two optional GenAI evidence tables only when requested. The source/test/runbook review and sixteen passing affected cases are recorded in the existing validation receipt under `completion_scope`; two preserved JUnit artifacts extend the current coverage ledger to 269 tracked paths. No new confirmed source defect was established: 25 findings remain, including 23 direct corrections and two native migration candidates. This delta supplements the historical inventory below and does not repeat or broaden its native acceptance claims.

**Current issue-reconciliation source:** `0b98050a86de137522fd426c0621cd384c5082c7` on `audit/2026-12-14-retail-evidence-reconciliation`, based on verified main `b7c7b95503a6b405ef007a16ff1ab51f6ccf6eef`. Tested local source `624e630d2bbb2ecf64b26dd54ad25eece42080da` has the identical complete Git tree. [Exact commands, source digests and preserved failures](docs/audit/2026-12-14/issue-reconciliation-validation.json) bind the current correction phases. [All 60 current Retail requirements](docs/audit/2026-12-14/issue-requirements.json), [all 153 overlapping historical annex identifiers](docs/audit/2026-12-14/issue-historical-annex.json) and [9 extra standalone legacy requirements](docs/audit/2026-12-14/issue-legacy-requirements.json) are individually accounted for. These inventories are separate namespaces and are not additive defect counts. Databricks access remains `DISABLED_BY_ADMIN / NOT_AVAILABLE`; no live Databricks resource was accessed or changed. Older lifecycle and continuation sections retain their historical evidence scope.

**Evidence-format follow-up:** [PR201](https://github.com/ChandraLKaikala/retail-ai-free-edition/pull/201) failed before tests because the credential scanner matched a verified source-file digest in an audit mapping. The replacement evidence uses separate path and digest fields, preserving every digest and requirement; no credential was exposed, no scanner rule or ignore entry changed, and the failed branch history remains intact. [The preserved failure and proof](docs/audit/2026-12-14/issue-reconciliation-validation.json) are separate from the required exact replacement-head CI result.

**Historical lifecycle source:** `6417f06690a96fc033fb5f35f587ec8fb051ffd2` on `audit/2026-12-14-retail-financial-lifecycle`. Tested local `2eadd89d830da0edecafc6e25c0738004f1681fb` has the identical source tree; owner main `ec5885853c8448c8d289a0f36bf7d65d154305ea` preserves the previous audit tree. [Exact source, test and review receipts](docs/audit/2026-12-14/lifecycle-validation.json) bind this phase. The final complete review-head CI result is supplied by the publication record, not asserted from older results.

## Decision and evidence boundary

**Repository corrections are ready for review; deployment acceptance is BLOCKED.** All 109 baseline tracked files, 17,089 physical text lines and 127 notebook cells were read and accounted for. This is 100% baseline source coverage, not 100% execution coverage or a guarantee of zero defects. No binary files exist in the baseline. 25 confirmed findings are recorded: 23 directly corrected locally, plus two versioned implementations requiring native historical verification and migration approval. Exact finding provenance distinguishes the original baseline, subsequent audit implementation and concurrent owner changes. The latter now have executable reconstruction, repeated refresh, fenced publication, reader adapters/artifacts, historical rollback and regression coverage; no native migration is claimed. Severity totals: P0 0, P1 9, P2 13, P3 3.

- Repository: `ChandraLKaikala/retail-ai-free-edition`; default branch `main`.
- Reviewed baseline: `81aa33572209a1119f5e50853b2259682cdba29a`, fetched clean from the latest default branch available at audit start.
- Current review branch: `audit/2026-12-14-retail-evidence-reconciliation`; initial correction commit: `5c10768f5b9c170ffa8e179d011611b39c2a79c7`. The later audit-introduced CI correction is identified by exact source hashes in the follow-up receipt and the enclosing final commit.
- [Coverage ledger](AUDIT_COVERAGE.csv) accounts for every final tracked path, retaining baseline counts/provenance and explicit review methods. The [added-file subset](docs/audit/2026-12-14/ADDED_FILE_REVIEW.csv) is a reconcilable subset of the main ledger, not an extra coverage denominator. [Baseline notebook cell receipt](docs/audit/2026-12-14/NOTEBOOK_CELL_REVIEW.csv) records the original cell ranges; the four added runner cells are bound in lifecycle-validation.json. [Historical source digests](docs/audit/2026-12-14/tested-source-digests.json) identify the earlier 89-source snapshot. The earlier [independent 25-file receipt](docs/audit/2026-12-14/independent_remaining_review.json) binds the previous implementation at b44075c. Continuation source hashes and exact affected commands are in continuation-validation.json; later independent review is recorded separately.
- Previous continuation source: `827cc85582066f3ac8d8b5eb03d3727265f777ec` (tree-identical to tested `daa8d1cd583aedf1628b1089b536a5fe733a4bb1`). That continuation passed **36 distinct affected cases/33 subtests** (27 money and 9 App cases); all 10 new regressions failed before correction. That continuation main collection was **416 cases**, with all 406 prior case IDs retained. Collection is not a full executed suite. Earlier integrated and targeted results remain historical evidence in the validation chronology; the final published exact-head CI result is supplied externally.
- Native Databricks execution, live data counts, model artifacts, warehouse/App permissions, dashboard sharing, checkpoint contents and resource binding readback were not verified. The connector is disabled by the workspace administrator and CLI credentials are unavailable. The actual Retail CLI validation attempt exited 1 at authentication. Prior documentation is historical evidence only.

The final coverage ledger contains every current tracked path, including the two ledgers themselves. The original 109-file ledger is preserved verbatim in `docs/audit/2026-12-14/BASELINE_COVERAGE.csv`; all subsequently added paths are an exact subset of the current ledger. Source and documentation lines are distinguished from generated evidence: JSON/XML/CSV/log records have complete structured review, with `reviewed_lines=0` to avoid presenting record parsing as line-by-line source review. Every current line and notebook cell is accounted for. The final immutable commit and the two self-referential ledger hashes are supplied by the external Git inventory.

## What, why and how

Retail AI demonstrates a synthetic retail lakehouse: deterministic source records become typed facts and business aggregates, quality checks publish a reconciled candidate, bounded ML trains and scores customers, and two independent triggered stream implementations update minute summaries. It supports portfolio demonstrations of ingestion, recovery, finance definitions, model lineage and governed consumption. Its exact USD candidate contract is implemented, but native historical accounting acceptance and migration are still pending. Processing is triggered, and synthetic ML performance does not establish real-customer validity.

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
| Flask App | Service-principal SQL access → predefined metrics/chat UI | Exact SQL allowlist, catalog validation, bounded rows/bytes/polling, three query slots, 15s shared service-identity cache for the legacy default, safe text rendering; optional candidate mode bypasses that cache | Partial results do not become successful cache entries; current live grants/auth remain unverified |
| AI/BI draft and Genie | Curated tables and existing score views → external consumption assets | Six dashboard datasets, eight widgets including header; Genie has sample questions/instructions/example SQL. These are independently managed workspace assets | Bundle excludes dashboard definition; JSON sync does not update Genie. Actual sharing, source match and benchmark answers require read-only live review |
| Candidate release lifecycle | Pinned money/stream receipts → immutable manifests, singleton release heads and retained-generation rollback | Reuses full-history candidates; no-change avoids duplicate publication; conditional updates fence concurrent/stale writers | Initial/partial candidates never resolve as releases; old published bindings remain readable after raw source advance; native transaction/runtime acceptance pending |
| Candidate consumers | Verified money/stream release pins → optional App responses and rendered dashboard/Genie review artifacts | Fixed financial SQL, before/after table/head fences, exact Decimal strings, explicit pre-refund labels | Default off; no legacy financial fallback; no deployment or sharing change; arbitrary Genie SQL version enforcement is not claimed |
| Release engineering | Immutable source, target overrides and saved plan → bound job/pipeline source | Eight sequential tasks, concurrency 1, protected resource checks, pinned actions/CLI/scanners, opt-in App deployment | No deployment, resource create/delete, schedule or permission change performed |

The original nine helper modules hold publication, quality, score, stream-policy, stream-metric, forecast, scenario, agent-evidence and reviewed-guide contracts. Four versioned migration helpers brought the earlier total to thirteen: the exact USD contract, batch monetary comparison, retained-stream reconciliation and isolated candidate materialization. Three lifecycle/consumer helpers now bring the total to sixteen: release publication/rollback, repeated refresh orchestration and optional consumer resolution/artifacts. Their full files and all maintenance/recovery scripts were included. `prepare_score_readers.py` mutates views and grants and therefore was inspected only. `smoke_score_publication.py` creates/drops its own fixtures and was not run against the workspace. Local Delta-RS acceptance uses generated temporary data instead.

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

Batch net revenue excludes tax, zeros cancelled orders and subtracts approved refunds; recognized order counts exclude cancellations. Product revenue aggregates sales, reviews and refunds separately to avoid join multiplication. Three-year CLV is a historical run-rate projection with a 30-day denominator floor, not a validated lifetime forecast. Recency risk is a deterministic label. The App product metric now says net revenue. Active monetary storage and stream outputs retain their v1 contracts. The implemented v2 candidates use exact Decimal money, correct cancellation recognition and explicit pre-refund streaming labels. They do not become active until native historical reconciliation and separately approved reader/publisher migration.

The churn target is future 30-day absence of order placement. Features use cutoff-available order counts, active days, recency and tenure; later status/refund changes are excluded. Four temporal cutoffs use data-watermark offsets 120/90/60/30 days. Training/validation share a customer-hash cohort at different times; gate/final use separate hash groups. Consequently this is not four wholly entity-disjoint samples. The fitted preprocessing is part of the model pipeline. Weekly promotion compares the candidate and incumbent on the same gate and reports a subsequent final window after fixing the decision. Synthetic uniform customer assignment carries little systematic individual discrimination; no new model accuracy or business benefit is claimed. [scikit-learn leakage guidance](https://scikit-learn.org/stable/common_pitfalls.html) supports fitting preprocessing without holdout leakage.

Model references include registry version, MLflow run and artifact digest. Daily scoring uses a bounded staging table, exact population/lineage checks and one canonical Delta publish. Monitoring preserves sampled predictions, delayed labels and feature quantiles. Forecast inputs require 84 covered dates; three baseline methods are selected on 21 rolling evaluation days, then evaluated on a separate 7-day holdout. Empty-demand WAPE stays null. Actual runtime package versions and registry load behavior remain blocked.

### Streaming, resources and governance

Both active paths preserve existing event/offset identities. Identical event-ID replay is deduplicated for sales; conflicting payloads fail. Active v1 state is ordered by event_time then event_id. V2 candidates additionally reject different latest payloads at a tied timestamp because event ID does not prove revision order; late and moved states are rebuilt from retained history and reconciled against incremental candidates. The Lakeflow path retains event history while its materialized query resolves current state. No unbounded streaming aggregation state is introduced, but retained Delta/event/manifest history grows and must be measured before approved retention work. Current code caps landed recovery dates, input files, driver metadata and model samples. There are no measured execution plans or job-duration improvements in this audit.

[Official Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) allow five concurrent job tasks/account, one active pipeline/type, one 2X-small warehouse and up to three Apps with 24-hour stop behavior, subject to fair use. The source uses sequential tasks and no paid/GPU infrastructure. Retail's optional pipeline competes for the shared pipeline allowance; repository concurrency groups cannot coordinate other repositories. [GitHub concurrency scope](https://docs.github.com/en/enterprise-cloud%40latest/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency) and current workspace inventory must be considered together. AvailableNow is finite triggered processing, per [Databricks serverless streaming](https://docs.databricks.com/aws/en/compute/serverless/streaming).

Source catalog defaults and Retail-prefixed schemas, model names, paths and bundle root are separate from the other projects. The default dev target uses `retail_demo_dev` and a paused job; the active free target keeps `workspace` and UNPAUSED. Explicit override/manual-notebook access and effective Unity Catalog permissions remain operator responsibilities and live blockers. No cross-project objects were touched.

Gitleaks 8.30.1 reported zero findings in all reachable Git refs and checkout at its recorded scan time. Hash-locked App 20 dependencies, identical Delta 6 dependencies and shared audit environment 45 packages had no reported advisory matches. Two direct runtime pins also had none; this does not scan the unknown complete managed runtime. All commands/scopes are in [root receipts](docs/audit/2026-12-14/root-receipts.json). No values from secrets were printed. Source review found bounded SQL allowlists and safe frontend text rendering; App/dashboards' actual service identity, sharing and least privilege are BLOCKED. [App authorization](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/auth) distinguishes service-principal access from per-user authorization.

### Executable candidate migration boundary

Both versioned paths default to read-only preparation. Batch mode is explicitly `off` in the unchanged daily workflow; the optional dry-run exits before publication or writes. The stream adapters read the two retained Bronze tables at explicit UUID/version pins and invoke one shared contract. Neither active stream checkpoint or v1 serving function changes. Approved preparation is limited to a distinct `retail_demo_candidate_<suffix>.retail_v2_candidates` namespace, with immutable plan-specific names and no automatic consumer updates.

Plans bind source IDs/versions, schemas, module digests and complete output content evidence. The hash uses null-preserving Spark JSON and sorted SHA-256 row digests, preserving duplicates and exact type context; it does not collect original payload rows. Persisted Delta outputs are checked against approved content before COMPLETE and in the strict verifier. PREPARED is not publication; partial/corrupt/nondeterministic candidates stay ineligible. Source replacement/advance, duplicate markers, wrong formats and unowned target collisions fail closed. Full historical scan/sort and iteration cost is explicit and requires native quota measurement.

Development review found and fixed positional Spark comparison after a USING join, receipt binding that initially checked only schema/caller frames, and Spark Connect temporary-view lifetime. Those transient implementation defects were detected before candidate acceptance and retained in the evidence. The integrated local suite then exposed the repository's conservative writer-mode policy gate. The new writer uses guarded create-only SQL with an owned temporary view through its action; no gate was weakened. Native platform behavior was not observed. See the [money](docs/MONETARY_MIGRATION.md) and [stream](docs/RETAIL_REALTIME_PARITY.md) runbooks and the validation chronology.

## Confirmed findings

The first fourteen findings and the later-discovered RET-APP-002 refer to the exact original baseline commit. RET-AUDIT-CI-001 was introduced during this audit. RET-SEC-001 arose in a separate concurrent owner commit; neither is mislabeled as an original baseline defect. The correction commit is recorded above. `CORRECTED_LOCAL_PASS` means source corrected and applicable local evidence passed; native deployment verification is still required. A missing native test is not converted into a defect or a pass.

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
| Evidence | Product Gold subtracts approved refunds; generated app SQL fixture returns 8.75 net and 1.25 refunds. |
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
| Evidence | Existing parity fixture with execution time 01:00 and end 02:00 is rejected only after correction. |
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
| Evidence | Root reproduction accepts 86,400,000 ms drift before; 33 helper tests pass after, including omitted default, malformed values and plan/live drift. |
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

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Original source:** `RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py`, baseline lines 212-219; notebook cell 9. Baseline SHA: `81aa33572209a1119f5e50853b2259682cdba29a`.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Batch Silver casts money to double; stream schemas also declare DOUBLE. |
| Evidence | Source types verified; generated representation probe0.1+0.2 gives0.30000000000000004 versus Decimal0.30. No live cent-level error is claimed. |
| Root cause | Historical schema predates exact decimal financial contract. |
| Technical impact | Exact decimal representation is not guaranteed; rounding only at outputs does not replace an exact storage contract. |
| Business impact | Accounting-grade precision acceptance is unmet. |
| Correction | Implemented retail-usd-decimal-v2 with source-derived DECIMAL(12, 2) atomic money, DECIMAL(22, 2) aggregates, DECIMAL(3, 2) rates, HALF_UP conversion, strict profile/key/currency/overflow/FK checks, eleven-source version-pinned historical comparisons, read-only default and approved isolated preparation. Repeated refresh, conditional release publication, version-pinned consumers and recorded-head rollback now complete the repository lifecycle. Python/SQL/App authoritative money text preserves Decimal cents; empty executive sums render unavailable. Original storage/readers remain unchanged pending native cutover. |
| Regression test | tests/test_monetary_contract.py; tests/test_money_migration_spark.py; tests/test_candidate_materialization.py; tests/test_app_rendering.py; integrated migration-final-pytest.xml. All 18 candidate frames exercised on generated local Spark data; no native execution. |
| Deployment implications | IMPLEMENTED_NATIVE_VERIFICATION_REQUIRED: native source profiles/history/types/Delta concurrency, approved discrepancies and reader plan must pass before separate preparation or cutover approval. Optional02 mode defaults off; no active table type altered. |
| Rollback implications | Keep original physical tables/versions and reader definitions; do not narrow types or reset checkpoints. Approve explicit rollback before migration. |
| Final verification status | IMPLEMENTED_NATIVE_VERIFICATION_REQUIRED |

### RET-STREAM-002 — P2 — Streaming cancellation accounting differs from batch Gold

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Original source:** `RetailAI_EndToEnd_Lakehouse/retail_realtime_sales.py`, baseline lines 13-22; notebook cell not applicable. Baseline SHA: `81aa33572209a1119f5e50853b2259682cdba29a`.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Shared stream helper subtracts discounts and counts current cancelled states; batch net_revenue zeros Cancelled and recognized-order count excludes them. |
| Evidence | Actual shared SQL fixture returns 40 revenue for Completed 30-3 plus Cancelled 15-2; batch-aligned cancellation result is 27. Existing managed-state test intentionally preserves current 40 output. |
| Root cause | Stream retained-state metric contract was not aligned with batch recognized sales. |
| Technical impact | Both streams can match each other while cancellation-aware revenue is wrong. |
| Business impact | Sales overstatement if cancelled source events are admitted. |
| Correction | Implemented shared status-aware v2 Decimal candidate on both pinned retained-Bronze adapters: separate attempted/recognized orders/customers, cancelled money zero, explicit pre-refund returned-order revenue, gross/discount/tax/AOV, strict unknown/invalid/conflicting identity checks, ambiguous latest-timestamp rejection, full historical/incremental parity, isolated preparation, repeated source-version refresh and fenced publication/rollback. Empty diagnostic windows retain explicit NO_SOURCE_EVIDENCE while previously published refreshes still require nonempty full-history agreement. Existing active v1 functions/checkpoints stay unchanged until native migration approval. |
| Regression test | tests/test_stream_candidate_contract.py; tests/test_stream_reconciliation_safety.py; tests/test_candidate_materialization.py. Generated fixture v2 revenue27 versus preserved legacy40; revised/late/duplicate/conflicting/empty/invalid/tied state, Decimal types and full/incremental parity tested. |
| Deployment implications | IMPLEMENTED_NATIVE_VERIFICATION_REQUIRED: actual source UUIDs/versions/retention, both native adapters, restart/concurrency/quotas and approved immutable candidate/consumer plans required. No checkpoint, source, sink or reader cutover performed. |
| Rollback implications | Retain baseline metric definition and snapshot evidence; version old/new semantics separately until approved consumer switch. Never reset offsets. |
| Final verification status | IMPLEMENTED_NATIVE_VERIFICATION_REQUIRED |

### RET-APP-002 — P2 — App chat treats HTTP error or malformed payload as an empty successful reply

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **Original source:** `extensions/app/app.py`, baseline lines 675-684; notebook cell not applicable. Baseline SHA: `81aa33572209a1119f5e50853b2259682cdba29a`.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | sendChat parses every response body and passes data.response directly to appendMessage, without checking HTTP status or requiring a nonblank response string; catch exposes raw exception messages. |
| Evidence | Independent execution of the original function with HTTP503 and DOM/HTTP doubles returned an empty bot reply with one request. The same reproduction after correction returns the safe temporary-unavailability message and re-enables the button. No browser/live App claim. |
| Root cause | Transport success and payload validity were not distinguished from a successful model/chat response. |
| Technical impact | HTTP503/error/malformed payloads can render blank or invalid replies and raw client exception text. |
| Business impact | Users receive no actionable failure explanation and may mistake an unavailable backend for an empty answer. |
| Correction | Require resp.ok and a nonblank string data.response; use one safe generic error, preserve textContent rendering and always restore button state in finally. |
| Regression test | tests/test_app_rendering.py executed original JavaScript with DOM/HTTP doubles for success, 503,malformed JSON,missing/numeric/blank response,network failure,blank input and repeated click; independent before/after reproduction in app-http-error-evidence.json. |
| Deployment implications | Optional App source only; live App deployment/resources/auth/sharing unchanged. Separate deployment approval and actual browser/native acceptance required. |
| Rollback implications | Use a reviewed App-source revert if necessary; preserve HTTP/payload checks unless a demonstrated compatibility defect warrants change. No data rollback. |
| Final verification status | CORRECTED_LOCAL_PASS |

## Audit follow-up: CI evidence and mandatory Spark regressions

The first review-branch CI run [49257445605](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/49257445605) failed during secret scanning, before tests were installed or run. Both reported values were independently proved to equal source-file SHA-256 digests in the exact local and published report commits. All 89 digests remain, represented as separate `path` and `sha256` fields. `.gitleaksignore` permits only four exact historical commit:file:rule:line fingerprints for those two identical-tree commits. No global rule/path exemption or history rewrite was made. Redacted HEAD, all-refs and current-checkout scans pass; a fabricated credential-shaped canary outside the fingerprints is still detected by the same rule. See [follow-up evidence](docs/audit/2026-12-14/ci-followup-evidence.json).

### RET-AUDIT-CI-001 — P2 — Audit-added Spark tests could silently skip in CI

**Introduced during the audit, not present in the original baseline.** At correction commit `5c10768f5b9c170ffa8e179d011611b39c2a79c7`, `tests/test_audit_spark_transformations.py: 1–10` used `pytest.importorskip`, while `.github/workflows/static-checks.yml: 43–62` installed/guarded only pytest and PyYAML. No notebook cell applies.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation | Two new actual Spark tests depended on an optional local import and an undeclared CI runtime dependency |
| Evidence | Initial CI stopped earlier at scanning; local simulated missing-dependency test independently proved the silent skip, and the CI-contract test also failed before correction |
| Root cause | Audit tests assumed the richer local environment without updating CI prerequisites |
| Technical/business impact | CI could omit transformation regressions while appearing green; test coverage claims would be incomplete |
| Correction | Required ordinary PySpark import, pinned test-only PySpark 3.5.8, immutable first-party setup-java action/Temurin 17, loopback binding and dependency import guard |
| Regression | Two new CI-contract tests, both real local Spark cases, full 330-case suite and independent workflow/credential review pass |
| Deployment implications | Only the credential-free validation job changes; deployment conditions, permissions, runtime dependencies and resources stay unchanged |
| Rollback implications | Preserve required dependencies and tests; do not restore skipping to mask a CI failure |
| Final verification status | CORRECTED_LOCAL_PASS; refreshed remote CI is still a separate gate |

## Concurrent owner changes and security checkpoint

The owner merged PR194 in commit `3c4558e2e5ca2a344165790acd441824ec3a1bc6` at **04:01:32 America/Chicago on December 14** (10:01:32 UTC). Subsequent merges advanced main to `e22623c86a0c0313a4fd98fa52a8dcf91190dc43`. The entire content delta from the published audit reports was one new five-line `.gitleaks.toml`; the other owner changes were merge history. The earlier security branch started from that main commit and replayed the pending CI follow-up, preserving every owner history commit and correcting the new config in place. No audit agent merged or rewrote the default branch.

Owner main run [49261486048](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/49261486048) reported **326 passed, one skipped, 37 passing subtests**; its deployment job was explicitly skipped. That specific run did not apply a deployment. Its scanner used the defective custom configuration and its test environment omitted required Spark coverage, so workflow success does not certify those checks. Actual current deployment variables, protected-environment policy and live bindings remain BLOCKED. See [concurrent evidence](docs/audit/2026-12-14/concurrent-owner-evidence.json).

### RET-SEC-001 — P1 — Concurrent owner configuration disabled default secret rules

**Source:** `.gitleaks.toml: 1–5` at owner commit `99f416c767caa8525c5dd94de6caceec0953e437`; no notebook cell. This file was absent from the original audit baseline.

| Required evidence | Assessment |
| --- | --- |
| Existing implementation / root cause | Custom config declared a path allowlist without extending built-in rules while trying to suppress verified source digests |
| Evidence | Exact owner config: zero findings/exit0 for a generated canary outside the allowlist; identical default-rule control: one finding/exit42; independently reproduced |
| Technical/business impact | Scanner success lacked the intended credential detection; no actual credential exposure was found |
| Correction | Keep config with explicit `[extend] useDefault=true`, remove broad path allowance, retain only four exact verified historical fingerprints |
| Regression | Security-policy test fails before and passes after; corrected scanner detects two canaries inside/outside the formerly exempt file; complete suite331 passes and HEAD/all-refs/current scans are clean |
| Deployment implications | CI-only; owner push deployment job was skipped, but current auto-deploy flags/environment and native state remain unverified |
| Rollback implications | Preserve default rules and narrow exceptions; do not restore the allowlist-only config or rewrite history |
| Final verification status | CORRECTED_LOCAL_PASS; fresh branch CI remains to be verified |

## Continuation findings confirmed against 07f0a8ec5ddd4c9763f8ae4f66fb370dbbd4352b

The requested narrow follow-up found the three defects below. RET-AUDIT-MONEY-001 was introduced in the optional candidate implementation during this audit; it is not an original-baseline defect. The App findings are anchored to the exact preceding review snapshot. This pass did not repeat the original 109-file audit or execute native processing.
### RET-AUDIT-MONEY-001 — P1 — Implicit Spark type coercion hides changed identities and multiplies candidate customer revenue

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **File:** `RetailAI_EndToEnd_Lakehouse/retail_money_migration.py`. **Before commit:** `07f0a8ec5ddd4c9763f8ae4f66fb370dbbd4352b`. **Exact source lines:** 251-257;279-286;300-316; notebook cell not applicable.

| Field | Evidence/disposition |
| --- | --- |
| Existing implementation | Foreign-key membership and candidate-to-legacy comparisons use implicit Spark equality without preserving key/non-money data types; Decimal ratio targets are not checked and ratios can compare through DOUBLE. |
| Evidence | Generated local Spark with unique STRING customer keys 01/1 and BIGINT order customer_id1 passes source checks and assigns27.00 to each customer while fact_orders totals27.00. STRING payment_id01 and BIGINT1 compare as unchanged with no missing keys. A Decimal margin change of 0.01 can compare equal through DOUBLE. Seven focused regressions fail before correction;27 affected money cases and 33 subtests pass after. See continuation-probes.json and continuation-money-before/after.xml. |
| Root cause | Implicit coercion is lossy for identifiers and exact Decimal ratios; uniqueness and foreign-key membership alone do not guarantee join cardinality when operand types differ. |
| Technical impact | Candidate joins can multiply aggregates, historical comparisons can hide identity changes, and unreviewed reader type changes can pass the prior guard. |
| Business impact | An operator could receive misleading migration evidence or a candidate attributing one order population to multiple customers. This was reproduced only with generated data; no live data incidence or migration is claimed. |
| Correction | Require exact source FK/PK types before joining and exact unchanged reader types before comparison. Allow only the declared monetary,discount_pct andmargin_pct Decimal targets; compare ratios against the observed legacy Decimal representation. No active pipeline or reader binding changes. |
| Regression test | tests/test_money_migration_spark.py::test_comparison_rejects_implicit_non_money_type_coercion (2 cases);::test_foreign_key_type_coercion_cannot_multiply_customer_revenue;::test_only_documented_decimal_ratio_type_changes_are_accepted (3 cases);::test_decimal_margin_comparison_does_not_round_back_through_binary_float |
| Deployment implications | Optional migration tooling only. Older dry-run receipts bind older module hashes and must be regenerated; no in-place candidate or consumer replacement. Native execution and any preparation/cutover still require approval. |
| Rollback implications | Keep the stricter validation unless a separately reviewed key/type migration is intended. A source revert can restore unsafe coercion; preserve all source history, existing candidates and receipt evidence. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-APP-003 — P2 — Metric request failures misrepresent pipeline history

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **File:** `extensions/app/app.py`. **Before commit:** `07f0a8ec5ddd4c9763f8ae4f66fb370dbbd4352b`. **Exact source lines:** 223-253;560-629; notebook cell not applicable.

| Field | Evidence/disposition |
| --- | --- |
| Existing implementation | The failure branch only replaced the metrics grid; the pipeline branch treated missing/error results as an empty successful read. The collector also marked a successful empty pipeline history unavailable. |
| Evidence | Root executed the shipped renderer/index with generated DOM/HTTP doubles or a compiled index function: two new cases fail before; the initial 8 App rendering cases pass, then the independently discovered collector gap is fixed and all 9 final App cases pass. Exact scopes, commands and source hashes are in continuation-validation.json; failure outcomes are in continuation-probes.json and continuation-app-before/after.xml. Zero browser/native cases. |
| Root cause | The failure branch only replaced the metrics grid; the pipeline branch treated missing/error results as an empty successful read. The collector also marked a successful empty pipeline history unavailable. |
| Technical impact | HTTP/network/malformed responses leave Loading visible; partial failures falsely claim no pipeline runs. |
| Business impact | HTTP/network/malformed responses leave Loading visible; partial failures falsely claim no pipeline runs. |
| Correction | Mark both panes unavailable on response failure, reject non-object payloads, and distinguish unavailable pipeline data from a valid empty array. Preserve successful pipeline_runs=[] in the collector while retaining query-error and missing/null scalar policies. |
| Regression test | tests/test_app_rendering.py::test_metrics_renderer_distinguishes_failed_pipeline_reads_from_empty_results; test_metrics_endpoint_preserves_empty_history_through_actual_renderer |
| Deployment implications | Requires separately approved update of the existing optional App; no resources, schedules, credentials or sharing changed. |
| Rollback implications | Revert the App rendering source only if required; preserve all data and resource bindings. |
| Final verification status | CORRECTED_LOCAL_PASS |

### RET-APP-004 — P3 — Available Tables labels ignore the configured catalog

**Repository:** `ChandraLKaikala/retail-ai-free-edition`. **File:** `extensions/app/app.py`. **Before commit:** `07f0a8ec5ddd4c9763f8ae4f66fb370dbbd4352b`. **Exact source lines:** 532-536;735-736; notebook cell not applicable.

| Field | Evidence/disposition |
| --- | --- |
| Existing implementation | The endpoint returned static workspace-prefixed table labels while SQL uses RETAIL_CATALOG. |
| Evidence | Root executed the shipped renderer/index with generated DOM/HTTP doubles or a compiled index function: two new cases fail before; all 8 App rendering cases pass after. Exact scopes, commands and source hashes are in continuation-validation.json; failure outcomes are in continuation-probes.json and continuation-app-before/after.xml. Zero browser/native cases. |
| Root cause | The endpoint returned static workspace-prefixed table labels while SQL uses RETAIL_CATALOG. |
| Technical impact | A valid isolated development catalog is described as workspace tables, misleading resource/binding verification. |
| Business impact | A valid isolated development catalog is described as workspace tables, misleading resource/binding verification. |
| Correction | Replace only the static table-label prefix with the startup-validated catalog when rendering the page. |
| Regression test | tests/test_app_rendering.py::test_available_table_labels_follow_the_configured_catalog |
| Deployment implications | Requires separately approved update of the existing optional App; no resources, schedules, credentials or sharing changed. |
| Rollback implications | Revert the App rendering source only if required; preserve all data and resource bindings. |
| Final verification status | CORRECTED_LOCAL_PASS |

## Blockers, suspected defects and optional work

No unverified suspicion is included in the confirmed 26 findings. The following questions require native evidence: current job/pipeline/resource bindings; existing checkpoint and table schema history; repeated full notebook order under the pinned environment; native concurrency and lost-acknowledgement behavior; multi-table dashboard/Genie read consistency; current deployed source SHA; model artifacts and predictions; effective grants/sharing; actual quota, memory, query-plan and latency measurements. These remain BLOCKED, including source-vs-workspace discrepancies that cannot currently be observed.

The exact-money and cancellation-aware implementations are complete within repository scope; native historical verification and approved migration execution remain required. Separately, optional enhancements are limited to measured needs: a durable source landing inventory if metadata scans prove costly, further consumer optimization only if measured native metadata cost requires it, and drift-triggered retraining only after enough matured synthetic/approved data supports useful thresholds. No new framework, model family, paid service or live permission change was introduced.

See [validation](VALIDATION_REPORT.md), [deployment safety](DEPLOYMENT_SAFETY_CHECKLIST.md), [rollback](ROLLBACK_PLAN.md), [remediation](REMEDIATION_REPORT.md) and [acceptance](FINAL_ACCEPTANCE_REPORT.md). The source review was distributed: the primary Retail reviewer read the non-CI files, and the root reviewer independently read 16 CI files. A separate reviewer completed the [independent second pass](docs/audit/2026-12-14/independent_review.json), including the final workflow/security follow-up: 118 primary executions covering 116 distinct cases and 127 subtests passed. These reruns are not added to any distinct-case total; 395 was the earlier security checkpoint. Native validation and refreshed remote CI remain separate gates.

The [independent security follow-up](docs/audit/2026-12-14/independent_security_followup.json) separately verifies the owner regression, default-rule correction and both canary paths. The earlier independent source review remains valid except for its explicitly superseded CI-test digest.

The preceding independent remaining-work review binds 25 changed source/test/project-document blobs at `b44075cee316ce46f2ed4bfe667c015481310ef9`: 18 full changed-file reviews and 7 changed-context reviews reusing the original complete baseline review. It records 31 guard/oracle cases at that checkpoint plus 33 subtests, 2 actual local Spark serialization cases whose bodies remain unchanged, and 11 direct fault/precision probes. No remaining reproducible source defect was found within that scope; native runtime and final exact-head CI remain separate gates.

The [continuation independent review](docs/audit/2026-12-14/independent_continuation_review.json) binds all 7 changed implementation/test/runbook paths to current source. Root independently ran the 7 new Spark cases; a separate reviewer ran 3 focused App cases plus direct collector/cache probes after finding and resolving the empty-success gap. Those 10 independent reruns are not added to the 36 primary affected passes. No remaining reproducible defect was found in this narrow scope; native/browser/full-CI limits remain explicit.

## Owner merge and preserved source equivalence

The owner merged PR197 at 06:31:14 America/Chicago on December 14, advancing main to `0c734221742f695b26ae57ed154b6c8db95c640f`. Its entire Git tree equals the previously reviewed 07f0a8e snapshot. The new isolated branch `audit/2026-12-14-retail-contract-guards` preserves that merge and replays only the three continuation commits. Current implementation `827cc85582066f3ac8d8b5eb03d3727265f777ec` is tree-identical to tested `daa8d1cd583aedf1628b1089b536a5fe733a4bb1`; [the equivalence receipt](docs/audit/2026-12-14/continuation-branch-equivalence.json) records every old/new commit and exact tree. Original test commands, failures and hashes remain attached to their actual executed source. No source test rerun is claimed or required solely for this identical-content replay. The owner push CI was still running when this metadata was prepared; its deployment outcome was not yet observed. No audit-agent merge, native processing, deployment or permission change occurred.

## Original money/stream findings — completed repository lifecycle

This pass closes the repository work that the prior runbooks explicitly deferred as a future publisher/reader release. It extends **RET-MONEY-001** and **RET-STREAM-002**; it does not inflate the finding count or imply that a native migration occurred. The current review branch adds repeated source-version refresh, immutable release manifests, conditional singleton-head publication, unchanged-source detection, strict version-pinned reader resolution, optional App routing, rendered dashboard/Genie review artifacts and recorded-head rollback. The optional notebook runner remains outside the eight-task workflow.

The [lifecycle runbook](docs/CANDIDATE_RELEASE_LIFECYCLE.md) gives exact APIs, output schemas, approval boundaries, retry procedures and costs. [Consumer instructions](docs/CANDIDATE_CONSUMERS.md) distinguish the dynamic App path from pinned dashboard/Genie review assets. All active defaults, original serving tables, checkpoints, resource bindings and schedules remain unchanged. A source that advances after publication no longer makes the historical candidate unreadable; a new publication still requires fresh source fences. Rollback advances the pointer epoch while retaining the highest accepted source frontier and every data/receipt table.

Evidence for this pass is recorded in [lifecycle validation](docs/audit/2026-12-14/lifecycle-validation.json), with exact source digests and independent scopes. Local protocol/metadata tests and generated Spark transformations are separate from native Delta concurrency, real warehouse/browser behavior and effective permissions. The final exact review-head CI outcome is recorded by the publication process, not inferred from collection or an older green run.

## Current inventory accounting

The final ledger accounts for **267 tracked files, 51,167 physical text lines and 131 notebook cells**. Source/document review covers 25,430 current lines; 25,737 generated evidence lines have structured all-record review, explicitly recorded with reviewed_lines=0. The 158 added paths are an exact subset of the ledger, and the original109-file denominator remains unchanged. Inventory coverage is 267/267 (100%); this is not an execution or zero-defect guarantee. The two mutually referencing CSV hashes and final enclosing commit are bound by the external immutable Git inventory.

## Latest tracker reconciliation and newly reproduced defects

The [sixty-row evidence map](docs/audit/2026-12-14/issue-requirements.json) includes both active and moved-completed Retail rows from the consolidated tracker. It resolves actual implementation/test paths and line ranges, hashes the current sources and retains earlier deployed/live labels as historical claims. A requirement, a test case and a confirmed defect are different counts. This pass adds 5 verified defects to the prior twenty; it does not claim sixty newly broken implementations or thousands of verified defects.

### RET-AUDIT-MONEY-002 — P2 — Candidate monetary means double-rounded

| Required evidence | Assessment |
| --- | --- |
| Baseline / exact locations | `b7c7b95503a6b405ef007a16ff1ab51f6ccf6eef`; `RetailAI_EndToEnd_Lakehouse/retail_money_migration.py` lines193,201,229 and `retail_candidate_consumers.py` lines158–162; ordinary modules, no notebook cells |
| Existing implementation / root cause | AVG of DECIMAL cents rounded the intermediate to six decimal places before the final cent rounding |
| Reproduction | 10,000×1.00 plus 9,999×1.01 =20,098.99 over19,999 orders; exact mean is below1.005 and rounds to1.00, while all four actual baseline projections returned1.01 |
| Technical / business impact | A one-cent error in candidate AOV/customer mean prevents accepting an exact historical accounting contract |
| Correction | Shared `money_ratio_sql` uses Decimal quotient/remainder, the aggregate cent bound and one HALF_UP decision; all candidate batch, streaming and optional App average paths use it |
| Regression | Actual mart/App/stream SQL; an independent Fraction oracle covers123 valid plus 9 invalid observations under 4 ANSI/precision modes; changed-module receipt tests require retained-history rebuild |
| Deployment | Legacy tables/checkpoints/readers remain unchanged. Old digests cannot certify the corrected candidate; rebuild full historical receipts and obtain native acceptance before approved cutover |
| Rollback | Revert the helper and callers together if necessary; preserve every old immutable output. Any later consumer rollback selects a separately verified historical generation |
| Final status | **FIXED AND VERIFIED** for local generated arithmetic/source; native historical migration remains **IMPLEMENTED — NATIVE VERIFICATION REQUIRED** |

### RET-CI-002 — P1 — Job environment specification drift escaped release checks

| Required evidence | Assessment |
| --- | --- |
| Baseline / exact location | `b7c7b95503a6b405ef007a16ff1ab51f6ccf6eef`; `.github/databricks_release_check.py` lines240–300, `check_job_entrypoints`; no notebook cells |
| Existing implementation / root cause | The task environment key was compared, but its declared runtime/dependency specification was omitted |
| Reproduction | Generated saved-plan, skip/readback and smoke-readback payloads accepted changed specs or missing/duplicate declarations under the same key; Retail has an explicit ML job environment |
| Technical / business impact | An unreviewed ML dependency/runtime contract could be accepted as matching the reviewed deployment |
| Correction | Validate complete environment declarations and every referenced key; reject missing, duplicate, malformed or different specs |
| Regression |36 targeted Retail guard tests pass, including 3 new methods. Cross-project probe counts remain in the root receipt and are not counted as Retail defects |
| Deployment / rollback | No resource setting changes. A future drifted plan now blocks; revert source/tests together only after reviewing loss of protection |
| Final status | **FIXED AND VERIFIED** for generated plan/readback guards; authenticated current workspace plan/readback remains **BLOCKED** |

R26 remains conditional: no accepted drift evidence justifies a new retraining trigger. R38 needs current effective App permissions after authorized access is restored. These are individual acceptance blockers, not newly confirmed source defects. The repository has 25 recorded findings: 23 direct local corrections, 2 versioned migration findings; P0=0/P1=9/P2=13/P3=3. Exact-head CI for this new review revision is required separately.

## Extended tracker reconciliation and UTC evidence boundaries

### RET-OPS-001 — P2 — Malformed enclosing schedule metadata aborts the read-only reporter

| Evidence | Assessment |
| --- | --- |
| Baseline locations | `.github/databricks_schedule_status.py` lines 19–39; `.github/databricks_schedule_status.py` lines 80–134 |
| Existing behavior | Six generated null/scalar/list schedule payloads abort the operational report with AttributeError. |
| Reproduction | Six generated null/scalar/list payloads reproduce AttributeError;14Retail helper cases and all six corrected probes pass. |
| Root cause | Schedule member values were validated, but the enclosing object was assumed to be a dictionary before get(). |
| Technical impact | Malformed or absent schedule metadata prevents operational reporting instead of retaining an unknown schedule and observed history. |
| Business impact | An operator loses useful run/failure evidence when schedule metadata cannot be evaluated. |
| Correction | Unknown enclosing shapes return SCHEDULE_NOT_EVALUATED; separately observed prior failures remain visible. |
| Regression | .github/test_databricks_schedule_status.py malformed schedule case with six subtest payloads. |
| Deployment | Read-only metadata helper only; no schedule/resource/workload changes. Actual live readback is blocked. |
| Rollback | Revert only the reporter commit if required; retain historical run evidence and investigate malformed metadata. No data, state or schedule rollback is involved. |
| Final verification | 14Retail unit cases pass; native reporting blocked. |

### RET-AGENT-001 — P2 — Optional agent evidence loses UTC identity at classic Spark timestamp boundaries

| Evidence | Assessment |
| --- | --- |
| Baseline locations | `RetailAI_EndToEnd_Lakehouse/05_genai_agent.py` lines 208–280, cell 8; `RetailAI_EndToEnd_Lakehouse/05_genai_agent.py` lines 282–309, cell 8; `RetailAI_EndToEnd_Lakehouse/05_genai_agent.py` lines 601–609, cell 16; `RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py` lines 109–124, cell 5; `RetailAI_EndToEnd_Lakehouse/05_genai_agent.py` lines 59–59, cell 4; `RetailAI_EndToEnd_Lakehouse/05_genai_agent.py` lines 447–499, cell 14; `RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py` lines 30–30, cell 3; `RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py` lines 31–32, cell 3; `RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py` lines 196–196, cell 5; `RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py` lines 198–200, cell 5 |
| Existing behavior | Classic Spark collects TIMESTAMP as a naive driver-local datetime and interprets naive Python write values in driver-local time. The agent compared them with naive UTC or stripped timezone from actual UTC instants. Under America/Chicago a future score can pass; exact48-hour alerts/evaluations can fail; UTC writer values shift6hours. |
| Reproduction | Actual generated local Spark3.5.8 tests preserve1MetricTool failure,3dependent-reader failures and1writer failure, with passing UTC controls. Driver timezone CST/CDT and timestamp converter source are recorded; no native reproduction is claimed. |
| Root cause | Session SQL timezone UTC does not change Python local-time serialization/deserialization. Removing tzinfo or treating collected naive values as UTC loses the represented instant. |
| Technical impact | Future or expired evidence can be misclassified; exact-window valid evidence can be rejected; written evaluation/validation instants and labelled operation timestamps can shift. |
| Business impact | Optional assistant responses and run-specific acceptance can appear fresh or fail against the wrong time, undermining audit evidence. |
| Correction | Score/quality/alert/operation freshness is decided in SQL; operation/evaluation collectors retain explicit offsets for the existing verifier; actual Spark interaction/evaluation/terminal/validation writes receive aware UTC values. Pure verifier fixture semantics and the48-hour threshold remain unchanged. |
| Regression | tests/test_agent_metric_sql.py19new parameterized actual-SQL/read-write cases;59affected agent/privacy tests pass, then6quote-portability cases pass. Privacy fixture import-path setup is explicit without changing its assertions. |
| Deployment | Notebook source changes require normal approved deployment. Schema, resource, schedule and checkpoint identities stay unchanged. No existing timestamp history is rewritten. |
| Rollback | Revert read/write boundary corrections together only through a reviewed commit; never bulk-shift historical timestamps without originating-timezone and source evidence plus approval. |
| Final verification | Generated SQL/read/write observations pass onUTCandChicago drivers; native behavior and old history need read-only verification. |

### RET-TIME-001 — P1 — Preserve UTC instants at Python/Spark serialization and historical reconciliation boundaries

| Evidence | Assessment |
| --- | --- |
| Baseline locations | `RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py` lines 44–44, cell 3; `RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py` lines 837–837, cell 9; `RetailAI_EndToEnd_Lakehouse/03_data_quality_checks.py` lines 49–49, cell 3; `RetailAI_EndToEnd_Lakehouse/03_data_quality_checks.py` lines 223–223, cell 3; `RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py` lines 48–48, cell 3; `RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py` lines 301–301, cell 8; `RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py` lines 314–314, cell 8; `RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py` lines 433–434, cell 8; `RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py` lines 468–468, cell 9; `RetailAI_EndToEnd_Lakehouse/retail_stream_reconciliation.py` lines 75–75 |
| Existing behavior | UTC offsets were removed from Bronze/quality/stream Python timestamp values and retained-history bounds before Spark serialization; collected event time was treated as naive UTC for lag. |
| Reproduction | Local Spark3.5.8 with SQL UTC and UTC/Chicago/Kolkata drivers: five of seven baseline cases fail; a stronger actual aggregate repeats two failures. A true in-window event is rejected as NO_SOURCE_EVIDENCE on Kolkata, and true60-second lag is reported21660or0. Current7cases and5quality/2retry fixture cases pass. See issue-core-utc-review.json. |
| Root cause | UTC offsets were discarded before Python datetime values entered createDataFrame, F.lit and SQL arguments. PySpark TimestampType and DatetimeConverter interpret naive values in the driver timezone. Collected TimestampType values were also treated as naive UTC when calculating lag, and validated UTC reconciliation interval bounds were stripped before F.lit. |
| Technical impact | A non-UTC driver shifts ingestion/quality/stream telemetry timestamps, misstates event lag, and selects the wrong closed UTC reconciliation interval. An engine-correct event within the requested interval is falsely reported as NO_SOURCE_EVIDENCE. The UTC driver control does not expose the error. |
| Business impact | Incorrect freshness/lag evidence can mislead operations, and a shifted retained-history interval can incorrectly reject or assess migration parity. No live data incident is asserted; deployed driver timezone and native behavior remain unverified. |
| Correction | Retain timezone-aware UTC clocks for Bronze, quality, microbatch and summary Python-to-Spark values. Keep duration arithmetic consistently aware. Calculate maximum accepted event epoch microseconds in the existing aggregate, then compare that numeric epoch with the aware UTC clock. No additional Spark action and no physical output schema change. Keep validated UTC-aware start/end bounds when constructing F.lit predicates in actual retained-history reconciliation. Keep the existing UTC business date and generator string semantics; leave notebook02 explicit UTC-session SQL timestamp strings unchanged. Update two existing behavioral fixture values to match the aware clock/numeric aggregate contract without changing any assertions. |
| Regression | tests/test_utc_spark_boundaries.py:3methods/7actual Spark cases; original actual-aggregate and UTC controls retained. Dependent quality/retry fixture assertions remain unchanged and pass. |
| Deployment | Timestamp schemas, checkpoint paths, source keys, resources and schedule remain unchanged. Reconciliation module digest changes invalidate previous no-change receipts. Fresh full retained-history dry-run/native parity is required before separately approved migration/cutover; no historical metadata was rewritten. |
| Rollback | Revert matching clock/duration/lag/window code through a reviewed new commit if necessary; retain raw events, checkpoints, Delta versions and immutable candidate releases. Do not shift any historical timestamp or reset state without source/runtime evidence and explicit approval. |
| Final verification | 7new local Spark cases plus5quality/2retry passes;2pure receipt probes reject old module digest. Native runtime/timezone exposure and historical reconciliation remain blocked. |

The 153-row historical annex has 100 repository implementations requiring current native verification, 51 blocked criteria and 2 scoped verified criteria. The blocked set includes 40 identifiers without an individual description or source reference in the supplied annex/older 261-row ledger, plus 11 specific optional-definition, retention, freshness, recovery or concurrency acceptance dependencies. RET-050 now has direct generated SQL comparisons; it is a validation gap, not another confirmed defect. RET-153 is supported by fresh read-only GitHub repository-setting evidence. Earlier native/live labels remain historical. See the [exact row-by-row reconciliation](docs/audit/2026-12-14/issue-historical-annex.json).
