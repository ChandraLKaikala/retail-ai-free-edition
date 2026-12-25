# Retail realtime parity check

Use [the read-only parity query](../sql/check_realtime_parity.sql) after the existing scheduled AvailableNow task and the existing on-demand Lakeflow pipeline have processed the same landing input. Compare a closed, nonempty period in a warehouse session reporting `UTC` or `Etc/UTC`, with minute-aligned `start_minute` and exclusive `end_minute` parameters no more than 24 hours apart. The query rejects an end later than its current execution timestamp. Supply the existing catalog as `target_catalog`.

The two active v1 streaming paths include cancelled orders in their retained sales calculation; batch Gold excludes them. The standard event generator emits Completed orders. Matching active streams therefore does not prove parity with refund-aware batch accounting. The versioned v2 implementation below corrects cancellation accounting and exact-money calculations in isolated candidates. Existing serving tables and checkpoints remain on v1 until historical/native acceptance and explicit reader-cutover approval.

The query finds orders with events in the selected window and compares all their retained source events, including revisions moved outside the window. It ignores identical redeliveries. Missing order IDs in the window and missing event IDs or timestamps in the retained histories block acceptance. Each selected event ID must belong to only one payload and order, even when another order using that ID falls outside the window. These checks use the retained Bronze tables. They do not inspect unrelated orders for unrelated defects.

Both Gold results must be nonempty, have unique minute and channel keys, and agree on every business column. The query also derives the expected minute and channel groups, order counts and distinct customer counts from AvailableNow Bronze. It selects each order’s latest event by timestamp and then event ID before filtering winners to the requested window. A later correction can remove an order from the window. Identical missing or stale groups and incorrect counts now yield `OUTPUT_MISMATCH` when the outputs are nonempty. Inspect `missing_count_groups` and `unexpected_count_groups` together. A wrong count on an existing key contributes to both. Two empty outputs remain `NO_OUTPUT_EVIDENCE`.

`MATCH` means the retained inputs agree, both serving outputs agree and the latest order states support the groups and counts. Money values are compared between the streams only. The query does not independently certify v1 monetary calculations or compare pipeline ingestion timestamps. A Lakeflow version that still sums historical events can legitimately report `OUTPUT_MISMATCH` when the AvailableNow path resolves current order state. Save the Databricks run and update IDs and compare again after the current-order implementation is deployed. The query uses the existing SQL warehouse and does not refresh either stream, write to a table, or change a checkpoint.


The streaming task and runtime validator require canonical positive Databricks workflow IDs. An empty ID means standalone inspection or execution. Scheduled landing recovery accepts only an explicit boolean and a canonical date through the current UTC date. Invalid options stop before volume or checkpoint setup. AvailableNow execution evidence accepts only a completed, uniquely identified
non-future attempt for the current checkpoint. Spark source-log filenames use
canonical numeric names such as `0` and `9.compact`. Zero-padded aliases make
maintenance evidence ambiguous. The notebook opens an attempt receipt after target setup, landing and source
construction, just before it starts AvailableNow. Databricks job task history
records startup failures before a receipt exists. The stream writes its
per-invocation monitoring summary before acknowledging success in the execution receipt. Finishing a failed
attempt tries to reconcile both records. A lost acknowledgement only counts as
success if the single matching terminal receipt reports exactly the committed
microbatch row count, including zero for an empty attempt. A missing or
conflicting count fails the task. The finalizer tries to record a failed
summary and preserves the existing terminal execution receipt for diagnosis.
A display error after finalization is
reported separately. If an audit write cannot complete, preserve the checkpoint
and compare the exact invocation across both tables before any repair.

## Versioned status-aware, exact-money candidate

Candidate AOV rounds an exact cent total divided by the recognized-order count through the shared quotient/remainder helper. This preserves HALF_UP at half-cent boundaries without an intermediate AVG rounding or binary-float conversion; all-cancelled buckets still have NULL AOV. See [the monetary contract](MONETARY_MIGRATION.md#precision-rounding-and-rejected-inputs). Existing physical metrics and pinned releases require the same separate native reconciliation and migration approval as the rest of this v2 candidate.

`retail_realtime_sales.candidate_frames` is the single v2 business definition for both retained-Bronze adapters in `retail_stream_reconciliation.py`. It selects a latest state per order from all retained events, converts observed amounts using the [USD Decimal contract](MONETARY_MIGRATION.md), and builds complete historical minute/channel outputs. It does not read either legacy Silver `net_revenue` field. Active notebook 06/06B functions remain unchanged; their new Markdown identifies this migration boundary.

| Candidate measure | Definition |
| --- | --- |
| `order_attempt_count` / `order_attempt_customer_count` | Latest orders / distinct customers of every accepted status, including Cancelled |
| `recognized_order_count` / `recognized_customer_count` | Latest orders / distinct customers whose status is Processing, Shipped, Completed or Returned |
| `cancelled_order_count` / `returned_order_count` | Separate latest-state status counts |
| `gross_sales`, `discounts`, `taxes` | Exact sums for recognized orders only; cancelled orders contribute zero |
| `pre_refund_revenue` | Recognized gross minus discounts, excluding taxes; cancelled orders contribute zero |
| `avg_pre_refund_order_value` | Pre-refund revenue divided by recognized order count, rounded HALF_UP to cents; NULL for zero recognized orders |

These recognition rules match the batch non-Cancelled filter; they are not proof of payment or accounting revenue recognition. Batch daily `unique_customers` counts attempts while batch store `unique_customers` counts recognized customers, so v2 exposes both names explicitly. A Returned status cannot establish the amount or approval of a refund. Stream payloads contain no refund/payment records: returned orders retain their **pre-refund** amount, whereas the batch monetary candidate subtracts approved refunds with its existing zero floor. Compare those measures only after accounting for that documented information difference. Shipping is absent and is not invented.

The generated cancellation fixture is Completed30−3 plus Cancelled15−2: v1 produces40; v2 produces27, gross30, discounts3, one recognized order/customer and two attempts/customers. Other fixtures cover all five accepted statuses, all-cancelled AOV, exact fractional/large amounts, revisions, late events, duplicate deliveries and moved buckets. This is generated local Spark evidence, not a claim that the default Completed-only producer caused a live discrepancy.

### Identity and historical/incremental reconciliation

Exact duplicate events are idempotent. Conflicting payloads for one event ID fail before any candidate publication. Two different payloads at the same **latest** timestamp for one order also fail: lexical event ID does not establish business revision order. Identical payloads with different IDs at that timestamp are harmless; the ID provides a stable representative only after that ambiguity check. Unknown/null statuses, missing required IDs, invalid channels, missing timestamps, invalid/negative/nonfinite/overflow amounts and discounts above their observed total fail with counts, without logging event bodies.

`incremental_candidate_frames(retained_history, changed_events, previous_state)` recomputes affected orders from retained history, preserves unaffected state, restores the declared column order and compares the entire result to a full historical rebuild. It rejects a missing change or an event absent from the pinned retained source. Late events cannot replace a newer state merely because they arrived later. A revision can move an order to another minute/channel; the old bucket disappears when no current order remains there. This migration check is intentionally a full reconciliation, not a new unbounded stateful streaming operator or a modification of an existing checkpoint.

The v2 receipt uses closed, whole-UTC-minute `[start,end)` bounds no more than24hours apart. It selects orders with an event in that interval and compares **all retained revisions for those orders**, including revisions outside it. Full historical candidates additionally require the entire retained input sets and output states/metrics to agree; differences outside the requested window block global candidate preparation. An empty source interval is `NO_SOURCE_EVIDENCE`. Initial acceptance continues to fail for that case. After a verified release exists, the optional refresh lifecycle can explicitly retain this window status while requiring nonempty, equal entire retained histories; this permits late/revised source versions whose event times fall outside the diagnostic interval. An empty output interval can be valid only when shared source evidence proves that latest revisions moved all cohort orders outside it. Minute buckets use latest-state event time; batch cohorts use order date. Those time grains are not interchangeable.

### Read-only native plan

Native execution is currently unverified because authorized Databricks access is unavailable. Obtain approval for the exact isolated synthetic native workload first. Preserve the existing sources, checkpoints, schedule and publication readers. In an approved UTC Spark session, inspect only the two Retail raw-history tables to obtain their Delta UUIDs/versions, then call the following API with the actual recorded values:

```python
from retail_stream_reconciliation import source_pin, prepare_stream_candidate

pins = {
    "available_now": source_pin(catalog, "available_now", available_uuid, available_version),
    "lakeflow": source_pin(catalog, "lakeflow", lakeflow_uuid, lakeflow_version),
}
review = prepare_stream_candidate(
    spark, catalog, pins, start_utc, end_utc, fixed_as_of_utc,
    exact_reviewed_git_sha, "retail_demo_candidate_review",
)
```

Default behavior performs read-only reconciliation and returns a JSON-serializable receipt/plan: source table names/UUIDs/versions, observed heads, full schemas, input counts and conversion counts, output counts, module SHA-256 digests, exact Git revision, Spark version, UTC bounds and immutable candidate names. It performs **zero persistent DDL or writes**. The `fixed_as_of_utc` value checks that the comparison interval has closed; source data is defined by its explicit Delta versions, not by an inferred event-time snapshot. An advancing/replaced source during the run invalidates the receipt. Additive ingestion columns are inventoried in source schemas and are excluded from business payload comparison.

### Approved preparation, strict verification and reader migration

After review of that exact receipt and separate explicit native-write approval, call the same function with `expected_receipt=review["receipt"]`, `approval_reference=<actual approval record>` and `opt_in=True`. It rebuilds and compares the same pins before using the shared `retail_candidate_materialization` helper. The target must be an already authorized catalog named `retail_demo_candidate_<suffix>`; active `workspace`, `retail_demo_dev`, every source catalog, other project namespaces and custom checkpoint paths are rejected. The helper creates only a `retail_v2_candidates` schema and immutable plan-specific tables in that isolated catalog. No catalog is automatically created. Before writing, materialization checks the source UUID both before and after reading its Delta history. Source versions must be signed 64-bit nonnegative integers from the service, and receipts must identify an actual nonzero Delta UUID.

The receipt binds every output's values/nulls/duplicate multiplicity and exact types using null-preserving Spark JSON row SHA-256 digests, sorted and streamed to a final SHA-256. Only row digests reach the driver. This full scan/sort costs compute; streamed memory can include the largest partition, and native quota/latency measurement remains required. A same-schema substituted value cannot reuse the original receipt. All receipt/candidate relations must identify as Delta tables.

An immutable PREPARED receipt comes first, outputs are written with create-only `CREATE TABLE ... USING DELTA AS SELECT` (no replacement or `IF NOT EXISTS`), exact schema/data readback follows, and COMPLETE is written last. A partial failure leaves its evidence in place and has no complete marker. A retry reuses only the identical prepared plan and exact output contents. A lost acknowledgement may be reconciled by exact readback; corruption, unowned name collisions, duplicate marker rows or changed source heads fail without overwrite or cleanup. The code contains no drop, retention reduction, active-table replacement or view rebinding.

Before considering a cutover, rerun `verify_materialized_candidate` with the original receipt, freshly rebuilt frames and original approval reference. It checks both markers, every output, current source UUIDs/heads and transformation digests. **A COMPLETE row alone does not make a reader eligible.** A source that has advanced requires a fresh plan before a new publication. An already published release remains readable through its pinned candidate UUIDs/versions even after raw sources advance; the release resolver distinguishes historical reader eligibility from new-publication freshness. These guards are covered by offline fake-storage fault tests, not native Delta concurrency proof.

Native acceptance must additionally demonstrate Delta/catalog behavior, duplicate/concurrent preparation, interrupted writes and lost acknowledgements, retained-history/time-travel availability, both actual stream adapters, restart behavior and quota/runtime bounds. The implemented [release/refresh/rollback lifecycle](CANDIDATE_RELEASE_LIFECYCLE.md) and [consumer adapters/artifact generator](CANDIDATE_CONSUMERS.md) now provide the concrete repository plan: explicit v2 fields, immutable version-pinned bindings and saved original-consumer artifacts. Native testing and separate approval are still required to deploy those bindings or change an active stream. The existing dashboard `revenue` field cannot silently become `pre_refund_revenue`. Keep the v1 tables/versions/checkpoints and recorded reader definitions for rollback; stop using an unaccepted candidate without deleting it. Neither preparation helper changes any reader, scheduled task or checkpoint.

### Repeated candidate operation

`plan_stream_refresh` captures both current raw-history table UUIDs/versions and the previous accepted source frontier, runs the shared full-history business contract, and returns a read-only review. `apply_candidate_refresh` requires explicit native approval and opt-in, rebuilds the exact receipt, reuses create-only materialization, then conditionally publishes one immutable release. Unchanged source/code returns a no-change result. Concurrent stale writers, partial outputs, conflicting events, corrupt retries and regressions fail before a new head becomes visible. `plan_candidate_rollback` selects only an actually recorded earlier head version and preserves the highest accepted source frontier. See the [complete operating procedure](CANDIDATE_RELEASE_LIFECYCLE.md) for exact APIs, optional notebook widgets and bounded reader fences. No existing checkpoint or scheduled task is changed.

## UTC boundaries in retained-history reconciliation

Keep validated UTC offsets on Python comparison bounds passed to Spark. The
session SQL timezone alone does not control the Python driver's naive timestamp
serialization. The current candidate comparison preserves aware UTC bounds;
AvailableNow metadata writers use aware UTC clocks and calculate event lag from
an epoch-microsecond aggregate, without another Spark action or a checkpoint
change. Generated tests cover UTC, America/Chicago and Asia/Kolkata drivers.
These are local tests, not verification of the existing native driver timezone.

The changed reconciliation module digest invalidates earlier no-change receipts.
Regenerate the complete retained-history dry-run and candidate with current
modules, then verify historical and incremental parity natively before approving
consumer cutover. Existing releases, raw events, physical tables and checkpoints
remain preserved. Do not shift historical timestamps without evidence of their
originating runtime and separate approval for the exact repair.

Interrupted-start recovery rejects future termination claims and requires the successful replay summary to start at or before the execution marker and finish during that execution.

Maintenance rejects checkpoint directories masquerading as numeric or compacted Spark logs, out-of-range signed Spark log offsets, malformed known offset-sequence metadata, and ambiguous raw or decoded landing URIs. Legacy normalized timestamp receipts may represent exact integral milliseconds as floats. It accepts valid percent escapes and decodes once before verifying the reviewed landing directory.
