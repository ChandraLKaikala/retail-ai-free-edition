# Retail backlog changes and acceptance

## What changed

The managed Lakeflow path now retains its existing Bronze/Silver event tables and
adds `orders_event_identity_pipeline` and `orders_current_pipeline` materialized
views. Event IDs are immutable: differing payloads fail an expectation. The
current view chooses one state per order by descending `(event_time,event_id)`.
The minute/channel aggregate reads that state and excludes cancellation states.
AvailableNow applies the same cancellation rule. The existing managed streaming
tables keep their types; this change does not require checkpoint deletion or a
full refresh. Materialized views may recompute retained history.

The deterministic agent now distinguishes average order value, cancelled orders,
predicted churn rate, cancelled/non-cancelled counts and revenue. A whole-request
grammar declines unsupported dates, customer IDs, channels, regions, detail or
grouping instead of dropping those qualifiers. Numeric fact checks use independent case expectations and
a separately written aggregate oracle over pinned input versions. The evaluator
does not reuse the tool SQL definitions; a wrong aggregation is a factual failure.
Retrieval checks compare cited chunks
with the source. `factual_correct=NULL` means no factual claim was evaluated;
appropriate refusals are measured separately and do not increase factual passes.
Every evaluation record links to a unique invocation-scoped interaction ID.

New weekly model candidates optionally use sigmoid calibration fitted only on
the temporal validation window. The base estimator is frozen; the candidate
calibrator is used only when validation Brier score improves. Gate and final
holdouts retain their existing roles. The final report adds reliability bins,
expected calibration error, Brier skill, and permutation importance on at most
1,000 final reporting rows. This is synthetic-data evidence, and feature
importance is model sensitivity rather than a causal or individual explanation.

Two descriptive Gold views add purchase-cohort retention and inventory velocity.
Cohort sizes use the first observed non-cancelled order; inactive months are
explicit zeros through the latest observed month. That last month is flagged.
Inventory rates use up to 28 observed calendar days per product and warehouse,
including zero-sale days. Days of cover is null for zero demand and zero for
nonpositive stock with positive demand. Replenishment is a 14-day demand baseline;
supplier lead times, desired service levels and full prehistory are not assumed.

## Local verification

Run the normal suite from the repository root:

```bash
python -m pytest -q
```

`tests/test_retail_backlog.py` executes the managed SQL against small SQLite
fixtures and checks replay, late arrival, equal-time ordering, cancellation,
event-ID conflicts, requested metric identity, false numeric answers, a mutated
tool SQL definition against the unchanged oracle, invocation
identity, invalid multi-day evidence and calibration boundaries. This does not
run the Lakeflow planner or its expectation engine.

The optional runtime smoke executes the actual new SQL with local Spark and the
calibration/explanation functions with scikit-learn:

```bash
python tests/retail_backlog_runtime_smoke.py
```

The implementation session passed that smoke with Python 3.12, Spark 3.5.8 and
scikit-learn 1.10.0. The GitHub workflow uses Python 3.11. Local results are not
Databricks deployment or managed-pipeline acceptance.

## Managed runtime acceptance

Use an isolated `retail_demo_*` catalog and the coordinated deployment runbook.
Keep the existing scheduled checkpoint intact. Start the optional managed
pipeline only within the available account pipeline capacity.

1. Land an order, its exact event-ID replay, a newer correction, an older late
   event, and an equal-timestamp event with a lexically larger event ID. Verify
   that `orders_current_pipeline` contains one row and the sales contribution
   exists only in the winning minute/channel group.
2. Land a newer cancellation. Verify that the current state remains auditable
   and the order contributes neither a sales count nor revenue. Then land a
   still older completed event and confirm the cancellation stays current.
3. In a separate fixture, reuse an event ID with a different payload. Confirm
   the managed expectation fails and no success acceptance is recorded.
4. Run `05_genai_agent` twice with the reviewed deployed source SHA-256. Verify
   factual failures are zero, unverified routes remain null, evaluation rows
   join to exactly one interaction, and separate executions have distinct IDs.
5. Run `07_runtime_validation` with `validate_optional_paths=true`. It checks
   event identities, canonical order membership, current-state Gold aggregates,
   agent factual results and log references. Missing requested outputs fail.

These managed checks have not been executed for this change. A read-only old
single-event comparison is not evidence for correction or cancellation cases.

## Multi-day weekly model acceptance

The model task accepts `source_commit`, populated from bundle variable
`deployment_commit` by the release coordinator. It must be a lowercase full
40-character commit SHA. A manual run may omit it, but an unidentified run does
not qualify for release acceptance. The task writes `source_commit` and
`observed_at` into `retail_ml.scoring_feature_profiles` alongside scoring and model
identities.

Observe at least three consecutive actual UTC completion dates within one UTC
release week. Each subsequent run must advance its feature cutoff and reuse the
same READY churn/segmentation versions, original training run and artifact
digests. Record complete registry inventories immediately before and after each
run. Inference days must leave those inventories unchanged. Check expected
customer coverage, unique predictions, valid probabilities and the runtime
validation results. A fallback is not acceptance of the candidate release.

Export a JSON object with `schema_version: 1`,
`repository: "ChandraLKaikala/retail-ai-free-edition"`, `source_commit` and `runs`.
Every run receipt must include:

| Field | Required evidence |
| --- | --- |
| `source_commit` | Same reviewed full commit as the enclosing record |
| `run_id`, `scoring_run_id` | Actual positive Jobs run ID and unique 32-character scoring UUID |
| `finished_at`, `status` | Actual UTC completion timestamp and `SUCCEEDED` |
| `runtime_checks_passed` | Boolean true after inspecting the run's checks |
| `feature_cutoff`, `release_week` | ISO dates; Monday release week containing the completion date |
| `mode`, `fallback_reason` | `release` or `inference`; subsequent days must be inference with null fallback |
| `scored_customers`, `distinct_customers`, `expected_customers` | Equal positive integer populations |
| `invalid_predictions` | Integer zero after null, nonfinite, range and identity checks |
| `models` | `churn_model` and `segmentation_model`, each with `version`, `run_id`, `status: "READY"`, `sha256`; plus `anomaly_run_id` |
| `registry_before`, `registry_after` | Complete `churn_model` and `segmentation_model` version lists, represented as positive decimal strings |

Run:

```bash
python scripts/check_model_release_acceptance.py observed-runs.json --source-commit FULL_COMMIT_SHA
```

The checker rejects reused runs, same-day replay, future timestamps, stale
feature cutoffs, cross-week receipts, changed source/model identities, missing
coverage and registry changes during inference. Its success state is
`RECORDED_EVIDENCE_VALIDATED`: it checks the supplied evidence, not its
authenticity. Keep the original Databricks run URLs, query results and artifact
exports with the commit-specific release record. Do not label fixture records
or repeated same-day runs as live multi-day acceptance.

**Status: live multi-day acceptance remains pending.** No subsequent-day run or
model promotion is fabricated by the checker or this change.

## API references

- [Databricks materialized views](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-materialized-view)
- [Databricks expectations](https://docs.databricks.com/aws/en/ldp/expectations)
- [scikit-learn probability calibration](https://scikit-learn.org/stable/modules/calibration)
- [scikit-learn permutation importance](https://scikit-learn.org/stable/modules/permutation_importance)
