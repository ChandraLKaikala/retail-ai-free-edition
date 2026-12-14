# Retail AI remediation report — December 14, 2026

Baseline `81aa33572209a1119f5e50853b2259682cdba29a` → correction commit `5c10768f5b9c170ffa8e179d011611b39c2a79c7`, branch `audit/2026-12-14-retail-ai`.

Twelve confirmed issues were corrected within repository scope. The full root-cause, exact baseline line/cell and rollback evidence is in [FULL_REPOSITORY_AUDIT.md](FULL_REPOSITORY_AUDIT.md); [machine-readable findings](docs/audit/2026-12-14/findings.json) is the corresponding index. Existing job/pipeline IDs, schedules, resource YAML, checkpoint locations, storage schemas, model artifacts and permissions were preserved. No workspace action occurred.

| Finding | Before → after | Regression/evidence |
| --- | --- | --- |
| RET-SETUP-001 | CREATE VOLUME exceptions were printed and execution continued to SETUP COMPLETE. → Raise a sanitized RuntimeError and require runtime validation before readiness claims. | test_audit_validation_guards.py::test_setup_fails_when_required_volume_cannot_be_created |
| RET-DQ-001 | Only rule SQL identity was authorized; severity was not validated. → Require exact critical/error/warning/informational names, preserving valid operator choices. | test_audit_validation_guards.py severity fixtures; existing quality gate tests |
| RET-INGEST-001 | The manifest query checked BRONZE_WRITTEN and TRANSFORMED only. → Count every null or non-CURATED receipt. | test_audit_validation_guards.py::test_runtime_validation_counts_every_unfinished_or_unknown_receipt |
| RET-CURATE-001 | Incremental publish skipped supplier_performance although expanded batches add products. → Refresh supplier aggregate for explicit expanded batches using existing merge/schema checks. | test_audit_validation_guards.py::test_supplier_aggregate_refreshes_when_expanded_products_are_ingested |
| RET-READ-001 | Notebook chat and RESULTS_DASHBOARD queried mutable serving tables without before/after curation-marker checks. → Fence curated chat reads; materialize dashboard results under matching publication markers; cap each result at 1000 rows and bound the interaction log. Sanitize dashboard diagnostics. | test_audit_reader_publication.py; test_retail_agent_evidence.py new guards; test_audit_spark_transformations.py::test_published_frame_is_materialized_before_source_changes |
| RET-ML-001 | The summary selected the most recent release payload independent of pinned prediction lineage. → Join release payload versions and run ID to the single pinned scoring identity; reject ambiguous matching receipts. | test_audit_reader_publication.py::test_model_summary_labels_follow_pinned_fallback_scores |
| RET-BI-001 | Sales filtered only dates at or after today minus 30. → Use inclusive today-minus 29 through today in the existing UTC session. | test_audit_validation_guards.py::test_results_dashboard_uses_exact_thirty_calendar_days |
| RET-APP-001 | App aliased product_kpis.total_revenue as gross_sales. → Rename response column and ordering alias net_revenue. | test_audit_validation_guards.py::test_app_product_revenue_is_labeled_net_of_refunds |
| RET-STREAM-001 | Bounds checked positive duration and maximum 24h but no current-time upper bound. → Require exclusive end no later than current_timestamp. | test_realtime_parity_query.py |
| RET-CI-001 | Check compared retries/timeouts but ignored min_retry_interval_millis and configured disable_auto_optimization. → Compare retry interval with API zero default and any explicit optimization policy with boolean typing. | .github/test_databricks_release_check.py; root-receipts.json |
| RET-DOC-001 | Quick start deployed and ran immediately; binding was recommended after deployment/generation. → Require identity/binding verification, predeployment adoption, saved-plan review and explicit deployment/run authorization. | Source/runbook cross-check; existing binding guard tests; no live deployment executed |
| RET-DOC-002 | Docs claimed automatic App deployment, cached agent evaluations, job-triggered Lakeflow, and input Delta versions in the curation marker; diagram placed unrelated paths in sequence. → Correct CI guide, data dictionary, notebook guide, source-vs-runtime boundary, helper count and lineage diagram; preserve historical observations as unverified history. | Full source/doc review and local relative-link validation |

## Smallest-change decisions

The existing generation/publication design, ingestion receipt model, training algorithms and dual streaming architecture remain. The supplier correction adds only an expanded-profile refresh; ordinary daily batches do not acquire another supplier scan. Existing already-curated isolated fixtures need an explicit same-batch reconciliation to repair prior counts. Curation version remains `retail-curation-v4` because the core formulas and schemas were not changed and the affected profile is already isolated.

Reader consistency is improved by checking existing publication identities. The dashboard materializes at most 1,000 rows before its second check, avoiding lazy execution after the guard. This adds bounded local materialization; native memory and latency are unmeasured. It does not add a cross-table transaction or independent-writer lock. Quality/operations/knowledge/realtime chat routes remain independently usable for diagnostics.

Existing valid test fixtures were extended with the new required publication/severity dependencies; no original assertion was removed or weakened. The final tests include two optional local Spark executions; if PySpark is absent in another environment, those two tests explicitly skip and cannot count as native acceptance. Intermediate fixture errors are preserved in validation evidence.

## Corrections withheld pending approval

`RET-MONEY-001`: persistent DOUBLE→DECIMAL requires observed maximum/minimum amounts, aggregate precision, explicit cent rounding, overflow handling and reader schema compatibility. Propose a staged exact-decimal projection and native comparison on retained synthetic history, followed by an approved migration. No source schema was silently changed.

`RET-STREAM-002`: propose a status-aware shared revenue expression and recognized-order aggregates consistent with batch definitions, then reconcile both historical sinks from retained event identities. The generated two-order fixture proves 40 versus 27 revenue. The existing fixture documenting current semantics remains unchanged. Do not change only future batches: that would leave mixed historical semantics. Never reset checkpoints to obtain a clean-looking result.
