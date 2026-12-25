# Retail v2 refresh, publication, reader migration and rollback

## Scope and current execution status

The repository now implements the ongoing release lifecycle for the Decimal monetary candidate (`RET-MONEY-001`) and status-aware streaming candidate (`RET-STREAM-002`). The existing reconstruction, reconciliation and immutable candidate materializer are reused. `retail_candidate_refresh.py` plans and applies each refresh; `retail_candidate_release.py` publishes one complete generation, resolves its version-pinned bindings and plans/applies rollback. [Candidate consumers](CANDIDATE_CONSUMERS.md) provide the optional App adapter and generated dashboard/Genie review artifacts.

This is implemented repository tooling, with generated local tests. **No native candidate, release head, reader cutover, workflow or schedule was created or changed by the audit.** Native execution remains administratively unavailable. Separate approval is still required for isolated native writes and for each eventual live consumer/deployment change. An approval-reference string records authorization already granted; it does not grant permission.

The active eight-task workflow, existing jobs/pipeline, `free` target, 22:00 America/Chicago schedule, v1 tables and checkpoints remain unchanged. The optional `CANDIDATE_RELEASE_RUNNER.py` is absent from the bundle task graph. Repeating a triggered refresh does not make it continuous real-time streaming.

## State and responsibilities

| Object | What it records | Update policy |
| --- | --- | --- |
| Existing candidate PREPARED/output/COMPLETE tables | Exact source versions, transformation digests, output schemas/content and the preparation approval | Existing create-only, plan-specific implementation; immutable, retained on partial failure |
| `<kind>_<release_id>_release` | One canonical JSON manifest binding the candidate plan, both marker table UUIDs/versions and every output UUID/version/schema/content digest | Create-only Delta table, exactly one row, version zero; conflicting names or modified manifests fail |
| `<kind>_release_head` | Exactly one row: `candidate_kind`, `epoch`, canonical `state_json` | One conditional Delta UPDATE selects a verified release; duplicate/malformed/recreated heads fail |
| Saved successful head receipt | Head table UUID, Delta version, epoch, selected release, operation identity and source frontier | Returned to the operator; keep it with the approved review for rollback |
| Generated consumer artifacts | Explicit immutable candidate relations and money/stream semantics | Local review artifacts until separately deployed; original asset definitions remain available |

All persistent lifecycle targets are restricted to `retail_demo_candidate_<suffix>.retail_v2_candidates`. The isolated catalog must already exist and be explicitly authorized. The code never creates a catalog, changes permissions, replaces an active table, resets a checkpoint, reduces retention or deletes an orphan.

Canonical receipt, release and refresh serialization rejects nonfinite values at any depth, including Python infinity produced by parsing JSON such as `1e999`. A freshly rehashed malformed receipt therefore fails before candidate queries or writes. Valid finite JSON retains identical bytes and digests; exact monetary strings retain their digits. This guard does not establish native parity. Because the materializer, publisher and refresher source digests changed, regenerate the complete historical native dry-run and approved refresh review against the final source revision when authorized access returns. Do not reuse an older source-bound review or alter an existing immutable generation to make its digest match.

```mermaid
flowchart TD
    A["Read-only refresh review"] --> B["Rebuild pinned candidate"]
    B --> C["Verify COMPLETE and output contents"]
    C --> D["Store immutable release manifest"]
    D --> E["Conditional head update"]
    E --> F["Resolve pinned consumer relations"]
    E --> G["Save head receipt"]
    G --> H["Review historical rollback"]
    H --> E
```

The head update is the publication boundary. Several candidate tables are not a cross-table transaction. Consumers choose an already complete immutable generation through one head; a failed candidate or orphan manifest is never chosen automatically. Delta's real concurrency/transaction behavior still needs native fault testing; fake-storage tests do not establish that result.

## Repeated refresh procedure

Complete the existing upstream ingestion/curation first. Money refresh requires a PUBLISHED legacy curation marker and CURATED manifest membership. Stream refresh requires both retained raw adapters to contain equivalent business history. This runner does not launch either upstream stream or repair unequal inputs.

```python
from datetime import date, datetime, timezone
from retail_candidate_refresh import (
    plan_money_refresh, plan_stream_refresh, apply_candidate_refresh,
)

money_review = plan_money_refresh(
    spark, "workspace", "retail_demo_candidate_review", date(2026, 12, 14),
)
# Inspect/save the complete receipt, differences, source interval and predecessor.
# Actual native writes are a separate approved step:
# money_result = apply_candidate_refresh(
#     spark, money_review, approval_reference="THE-ACTUAL-NATIVE-APPROVAL", opt_in=True,
# )

stream_review = plan_stream_refresh(
    spark, "workspace", "retail_demo_candidate_review",
    datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc),
    datetime(2026, 12, 14, 12, 1, tzinfo=timezone.utc),
    datetime(2026, 12, 14, 13, 0, tzinfo=timezone.utc),
    exact_reviewed_git_sha,
)
```

Use actual closed UTC bounds and the exact reviewed Git SHA; the dates above are examples, not native execution evidence. The Spark session must explicitly use UTC. `apply_candidate_refresh(..., opt_in=False)` returns a read-only plan. The notebook runner exposes the same `plan_money`, `plan_stream`, `apply_refresh`, `plan_rollback`, `apply_release` and `resolve` operations and defaults to planning. It does not silently approve the plan it just generated.

For the next period, call the same planner again after upstream completion. The review records the previous accepted source frontier and the newly pinned versions. It reconstructs the whole retained candidate so cancellations, revisions, late arrivals and historical money remain consistent. It is a full retained-history refresh with version-based change detection, not a checkpoint-owning incremental sink. No new state-store/checkpoint identity is introduced.

An unchanged source set and transformation contract produces `NO_SOURCE_OR_CONTRACT_CHANGE`; no duplicate candidate or head epoch is created. Money also compares its fixed as-of date because CLV/executive fields depend on it. An unchanged stream source can skip recomputation even when the requested diagnostic window changes; that result does **not** certify new event-time observations.

Initial stream acceptance still requires a nonempty source window. After a verified release exists, a new Delta version can contain late/revised records whose event times precede the requested window. That refresh may accept an empty **diagnostic** window only if the entire retained history is nonempty and equivalent across both adapters and all candidate outputs agree. The receipt explicitly records `NO_SOURCE_EVIDENCE` for that event-time window. Empty retained histories, conflicting identities/statuses and unequal histories continue to fail. This distinction prevents either losing late corrections or falsely claiming interval parity.

Money changes retain detailed per-column and exact Decimal comparison evidence. Review unexplained differences before approving a refresh, including date-dependent outputs and item/header rounding. A source table UUID replacement or source-version regression requires a separately reviewed migration; the normal refresh cannot adopt it automatically. The existing 1,000 batch-group receipt budget also remains explicit and fails rather than collecting unbounded metadata.

## Publication, retry and concurrent writers

`plan_candidate_release` independently verifies the completed candidate markers and scans persisted output content against the original receipt. It pins the output/marker table identities and versions, rechecks current source heads and records the exact predecessor head. It is read-only. `publish_candidate_release` accepts only this unchanged operation, current publisher source and explicit native approval.

The writer stores the immutable release manifest, rechecks source/output identities, then updates the head only where its observed epoch and canonical old state still match. It never retries against a different predecessor automatically. A competing writer that wins first makes the stale operation fail. Normal publications preserve exact source key sets/UUIDs and require nondecreasing versions.

Interrupted candidate or manifest writes remain as evidence. A retry verifies the same contents before resuming. The canonical empty head can be reused after an interrupted first publication. A lost pointer-update acknowledgement is recovered only when the exact operation, release, approval reference, epoch and source frontier are visible. A successful old refresh can be acknowledged after raw sources advance; its selected immutable candidate is still the same release. If another release has since won, the old operation is stale and cannot move the head backwards.

A source can advance immediately after the final pre-publication check: the manifest still certifies its pinned as-of inputs, not a promise that the workspace remains frozen forever. The single head fence prevents an older concurrent candidate from replacing a newer accepted head. Native testing must verify optimistic Delta conflict behavior; offline tests demonstrate the intended protocol and guards only.

## Consumer resolution and migration

`resolve_candidate_release(spark, catalog, kind)` returns `head`, `release` and `bindings`. Each binding has `table`, `table_id`, `version`, `schema` and `content`; `relation_sql(binding)` emits a validated `table VERSION AS OF version` relation. Resolution verifies the exact one-row head, immutable manifest, both completion markers and every output UUID/version. It intentionally does not require raw source heads to remain unchanged after publication and does not repeat full output scans for every display request.

A caller must resolve again **after materializing its query result**, comparing the complete resolution, so table-name replacement or a head update during the query cannot escape the fence. A lazy DataFrame returned before that check is insufficient. The optional consumer adapter performs the corresponding SQL-transport checks; see its runbook for App opt-in, request/cache isolation and rendered artifacts. Native warehouse metadata round-trips must be measured before enabling the adapter.

Money and stream release heads are independent. An App request or artifact that uses both records both identities; neither head claims cross-project or cross-contract atomicity. Operational quality/model datasets that remain legacy are labeled separately. Streaming fields remain `pre_refund_revenue`, `avg_pre_refund_order_value` and explicit recognized/attempt counts; they are never silently relabeled refund-adjusted revenue.

Before an actual consumer switch, save its original queries/configuration/resource binding and approval, test the exact rendered candidate artifact and its Decimal display in the real warehouse/browser, and preserve every historical/pinned asset. The code supplies the adapters and renderable plans; deployment/sharing/permission operations remain a separate approval boundary. A source-code artifact is not evidence that an independently managed workspace dashboard or Genie space was changed.

## Executable rollback

Save the exact `result['head']` returned by every successful publication. To return the isolated candidate channel to a previously published generation:

```python
from retail_candidate_release import plan_candidate_rollback, publish_candidate_release

rollback_review = plan_candidate_rollback(
    spark, "retail_demo_candidate_review", "money", saved_prior_head_receipt,
)
# After separate approval:
# rollback_result = publish_candidate_release(
#     spark, rollback_review, approval_reference="THE-ACTUAL-ROLLBACK-APPROVAL", opt_in=True,
# )
```

The planner reads the exact recorded Delta version of the same head table UUID and verifies that it contains an earlier published epoch. A merely prepared/orphan release is not a rollback target. It revalidates retained candidate markers/output contents, then produces an operation fenced against the current head. Applying it advances the head epoch while selecting the older immutable release. The highest previously accepted source frontier remains intact, so the next normal refresh cannot silently publish a regressed source set after rollback.

If the recorded head history or candidate versions are unavailable, rollback fails and preserves the current release. Do not reduce retention or run VACUUM to make a test easier. No candidate/source table is restored in place, and newer records are never overwritten with old data. For a separate active-consumer deployment rollback, restore the saved original adapter/environment/artifact binding under approval; do not delete the candidate history. A failed native acceptance leaves all active v1 readers unchanged.

## Verification boundaries and operating cost

Local protocol tests inject partial preparation, manifest interruption, lost acknowledgements, competing conditional updates, source advancement/replacement, duplicate head rows, corrupt output/manifest content, stale approvals and unavailable rollback history. Generated Spark tests exercise actual status/Decimal transformations, full-history parity, late revisions and empty diagnostic windows. These results are distinct from native Delta concurrency, Unity Catalog access, real SQL warehouse/browser rendering and quota measurements.

A full refresh rebuilds retained outputs and hashes/sorts their rows; publication/rollback planning and application also verify approved persisted content. This intentionally adds validation work rather than introducing an unmeasured incremental shortcut. The reader path uses bounded metadata checks, not output-wide hashing. Measure native duration, serverless/warehouse quota, metadata round-trips and retained storage before approving an operating cadence. The repository does not promise performance or deployment readiness from offline timings.

A read pin checks that the Delta identity stays stable across history lookup and the versioned metadata read. A recovered publication acknowledgement requires the recorded immutable manifest and a final head read. A no-change apply also rechecks the source frontier and head after resolving the selected release.

## Verifying the reviewed generation

Refresh checks the source interval, source catalog, requested date or source revision and candidate plan against the reviewed receipt before materialization. A no-change result must refer to the exact receipt selected by the current release. A retry can still recover a completed publication. A new write requires the reviewed writer and transformation sources. Regenerate source-bound dry runs and refresh approvals for this revision before any native execution.

Catalog isolation takes case-insensitive Unity Catalog names into account. A release requires nonzero Delta identities and a head epoch no greater than its Delta version. The selected manifest must belong to the same catalog and kind. A published head must carry the manifest’s source versions. Rollback retains an equal or later version for each original source identity. The stream reconciliation checks observed history versions as signed 64-bit integers and rejects a source pin newer than its observed head.

Local regression checks use synthetic versioned storage and generated receipts. They do not establish native concurrency, deployment or live reader acceptance.
