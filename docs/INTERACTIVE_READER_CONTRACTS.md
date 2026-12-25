# Interactive reader contracts

The manual agent validates score, quality, alert and operation timestamps in the SQL query against
the query's current timestamp, preserving its inclusive 48-hour freshness window
and rejecting future evidence. This avoids treating a classic Spark timestamp
deserialized in the Python driver's local timezone as UTC. Generated tests execute
the actual grouped-sales and predicted-rate SQL and exercise normal, exact-boundary,
expired and future evidence under both UTC and America/Chicago driver timezones.
Optional evaluation validation collects explicit timestamp offsets before checking
the exact source/run identity; operation answers retain the actual UTC instant.
Agent interactions, evaluation rows and terminal receipts, plus runtime validation
rows and receipts, keep timezone-aware UTC values at the Spark write boundary.
Otherwise a non-UTC Python driver can reinterpret a naive UTC wall clock as local
time. Tests round-trip the actual writer timestamps through Spark and compare exact
epoch microseconds under both driver timezones. Existing persisted timestamps are
unchanged; review any old evidence from a non-UTC driver before accepting it.
These tests do not certify live Databricks evidence. See the official
[query timestamp semantics](https://docs.databricks.com/aws/en/sql/language-manual/functions/current_timestamp).

The manual notebook agent no longer silently falls back to the adopted catalog when discovery fails. Knowledge search validates input and result limits, rejects incomplete/duplicate chunk evidence, and bounds title output. Customer lookup validates canonical identifiers and rejects ambiguous matches. Inventory, churn, anomaly and realtime readers enforce integer limits before SQL; ranking ties are deterministic. Quality summaries are bounded and unique, executive KPI snapshots must be singular, and ML summary counts must reconcile with the pinned segmentation. Realtime permission or query errors are not reported as empty data. Score projection sources require safe SQL identifiers and isolated scenarios require a canonical calendar date. These are offline source and mocked-reader checks, not live App permissions or warehouse load tests. No live data or resource was changed.

Curated answers in `AGENT_CHAT` require the same completed curation marker before and after the query. Diagnostic quality, operations, knowledge and realtime routes remain independently available. Score pinning checks the physical Delta table identity in addition to its version to detect replacement. These checks cannot lock an independent writer. Model names come from the verified release matching the pinned scores, including a fallback release, rather than the newest weekly receipt. Ambiguous, oversized, or nonfinite release metadata leaves model labels unavailable.

`RESULTS_DASHBOARD` materializes each query under matching publication readbacks, rejects results exceeding 1,000 rows, and displays the resulting bounded frame. Its interaction log explicitly requests the latest 1,000 records. The 30-day sales window includes today and the previous 29 UTC dates, excluding future dates. Different cells can still represent different completed publications. The checks depend on cooperative writers updating the control marker and are not a cross-table transaction or a lock against independent writers.

## Manual agent retries

Run one evaluation at a time because the latest evaluation snapshot is shared.
When a retry starts with a previously failed 32-hex evaluation ID, notebook
`05_genai_agent` saves the prior failure summary in `retail_monitoring.pipeline_runs`
and sets the canonical receipt to `RUNNING` in one Delta MERGE. Multiple matching
canonical receipts block the retry. Investigate them before trying again.

The summary ID is `<evaluation ID>:failed:<start microseconds>:<end microseconds>`
in UTC, using `unknown` for missing timestamps. Identical attempt keys are
inserted at most once by this serialized writer. Each summary retains the failure
status, timing and row count. It omits diagnostic text, project version, prompts
and answers. Summary rows may appear in recent notebook history. Only the exact
32-hex ID and notebook qualify for the optional acceptance check in
`07_runtime_validation`. Earlier interactions and case details for the same ID
can still be replaced. This does not recover failures already overwritten.

## Manual agent quality evidence

Notebook `05_genai_agent` uses two bounded results for a quality answer. The
single fresh KPI and the reviewed rule summary must agree on the run, the PASS,
FAIL and ERROR counts, and the pass percentage rounded to tenths. Repeated or
blank rule IDs invalidate the summary even across different datasets. A
`PASSED` gate cannot contain execution errors, critical or error-level failures,
or empty datasets. Warning and informational failures can be nonblocking.

`SUCCESS` means the agent answered accurately. The reported gate can be
`FAILED` even at 100% because publication can fail after rule evaluation.
Contradictory evidence returns `UNAVAILABLE`. The evaluator compares the
reported gate and run with the KPI and recomputes the counts and rate from
rule results and checks the exact response text.

Contract version 9 added `quality_run_id` and `quality_gate` to every row of
`retail_genai.evaluation_results` on the next manual evaluation. The existing
single-snapshot writer replaces that table and schema as usual. Existing
interaction history is separate. Do not backfill unknown lineage into earlier
snapshots. Use the matching versions of `05`, `07` and `retail_agent_contract`
together, including after rollback, and rerun the manual evaluation.

A quality-only rerun can leave the curated publication and the score version
unchanged. Before and after publishing evaluation evidence, `05` checks the
quality run and gate against one fresh KPI and the current rules. The rule
timestamps and counts must reconcile with the KPI. Partially replaced,
ambiguous, future or older-than-48-hour quality evidence fails the check.
When optional validation is requested, `07` checks the same identity around
acceptance and rejects earlier cases after a quality rerun. The daily score
lineage check stays independent. These readbacks detect changes at the checks
and do not lock other writers. Run quality and evaluation sequentially.


## Anomaly and operations evaluation

Contract version 10 checks the complete response and the ordered details
against independent reads made once per optional evaluation. The anomaly
reference counts positive raw scores before applying the existing top-500
event limit. It recomputes severity and compares up to three recent alerts.
The operations reference checks up to five recorded notebook outcomes,
excluding the agent itself, with their exact UTC end times. These historical
outcomes do not establish current job activity.

Reordered, duplicate or malformed examples and unsupported extra statements
cannot certify an answer. If recent runs change during evaluation, review the
new outcomes and retry when stable. The case IDs and table schemas are
unchanged. Run a fresh evaluation for optional acceptance of the updated source.

The manual GenAI grouped-sales answers reconcile the date-and-channel grain of Gold before totaling amounts. Duplicate keys, missing or invalid amounts, and unsupported channels make the grouped report unavailable. The evaluation independently totals Silver order rows, where more than one order per date and channel is expected.

The all-history cancelled-order count reconciles unique Gold date-and-channel rows and full, nonnegative cancellation amounts before returning a count. Older valid groups remain part of the total. Malformed groups make the result unavailable.
