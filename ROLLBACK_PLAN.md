# Retail AI rollback plan — December 14, 2026

**Current issue-reconciliation source:** `0b98050a86de137522fd426c0621cd384c5082c7` on `audit/2026-12-14-retail-evidence-reconciliation`, based on verified main `b7c7b95503a6b405ef007a16ff1ab51f6ccf6eef`. Tested local source `624e630d2bbb2ecf64b26dd54ad25eece42080da` has the identical complete Git tree. [Exact commands, source digests and preserved failures](docs/audit/2026-12-14/issue-reconciliation-validation.json) bind the current correction phases. [All 60 current Retail requirements](docs/audit/2026-12-14/issue-requirements.json), [all 153 overlapping historical annex identifiers](docs/audit/2026-12-14/issue-historical-annex.json) and [9 extra standalone legacy requirements](docs/audit/2026-12-14/issue-legacy-requirements.json) are individually accounted for. These inventories are separate namespaces and are not additive defect counts. Databricks access remains `DISABLED_BY_ADMIN / NOT_AVAILABLE`; no live Databricks resource was accessed or changed. Older lifecycle and continuation sections retain their historical evidence scope.

**Evidence-format follow-up:** [PR201](https://github.com/ChandraLKaikala/retail-ai-free-edition/pull/201) failed before tests because the credential scanner matched a verified source-file digest in an audit mapping. The replacement evidence uses separate path and digest fields, preserving every digest and requirement; no credential was exposed, no scanner rule or ignore entry changed, and the failed branch history remains intact. [The preserved failure and proof](docs/audit/2026-12-14/issue-reconciliation-validation.json) are separate from the required exact replacement-head CI result.

**Historical lifecycle source:** `6417f06690a96fc033fb5f35f587ec8fb051ffd2` on `audit/2026-12-14-retail-financial-lifecycle`. Tested local `2eadd89d830da0edecafc6e25c0738004f1681fb` has the identical source tree; owner main `ec5885853c8448c8d289a0f36bf7d65d154305ea` preserves the previous audit tree. [Exact source, test and review receipts](docs/audit/2026-12-14/lifecycle-validation.json) bind this phase. The final complete review-head CI result is supplied by the publication record, not asserted from older results.

## Present state

The audit agent changed review-branch source and artifacts only. Initial corrections were `5c10768f5b9c170ffa8e179d011611b39c2a79c7`; previous continuation implementation is `827cc85582066f3ac8d8b5eb03d3727265f777ec`, following owner main `0c734221742f695b26ae57ed154b6c8db95c640f`. No audit-agent workspace deployment or data modification occurred. The owner separately merged earlier work; current live state and any resulting rollback requirements have not been verified, so no blanket claim that live rollback is unnecessary is made. A source rollback must be a reviewed new revert commit, not a force push or history rewrite. Preserve the audit evidence and baseline references even if a correction is reverted.

Before any later approved deployment, export resource IDs, task graph/schedule, existing bindings, source/module digests, table versions, publication identities, model versions/aliases and consumer configuration. These exports are evidence; their absence must block rollback claims. Never delete/recreate resources, erase checkpoints, run a full refresh or restore data merely to make tests pass.

## Correction-specific rollback

| Correction | Safe rollback boundary and consequence | Native evidence required if already deployed |
| --- | --- | --- |
| RET-SETUP-001 | Revert only setup handling if necessary; retain schemas/Volume/history. Reverting restores misleading success and raw-error risk, so prefer fixing the underlying storage permission | Denied-permission setup must fail cleanly; no subsequent task may start |
| RET-DQ-001 | Restore previous source only through review; do not rewrite rule severities or bypass quality failures. Existing invalid metadata needs operator correction | Record exact invalid rules without secret content and verify valid operator thresholds/severity remain unchanged |
| RET-INGEST-001 | Revert the acceptance query only if a proven contract demands it; do not mark unfinished manifests CURATED | Replay unfinished generated receipts and show acceptance fails until actual curation completes |
| RET-CURATE-001 | Revert expanded supplier refresh only. Already refreshed supplier aggregates need no deletion; do not restore an entire historical table merely to remove correct counts | Reconcile affected supplier keys against retained product state; stage any required data correction with explicit approval |
| RET-READ-001 | Revert notebook/helper callers together to keep imports consistent. Existing serving data and publication markers remain | Verify marker and reader protocol with pending/changing generations. Reverting reopens inconsistent-read exposure; preserve bounded behavior where possible |
| RET-ML-001 | Revert summary SQL only; never change model aliases, prediction rows or releases as a display rollback | Confirm actual pinned score run/version and matching release manifest; do not label fallback predictions as newest release |
| RET-BI-001 | Revert date filter only if an approved business window changes. No historical data correction | Boundary fixtures for UTC today, today-minus29, excluded older and future dates |
| RET-APP-001 | Revert response alias if an approved client contract requires it; then clearly label net revenue in the UI. No monetary data rewrite | Check consumers of the `net_revenue` response field; rollback App source separately and only with deployment approval |
| RET-STREAM-001 | Revert only read-only parity bounds; checkpoints/offsets/sinks untouched | Retain closed-interval source and comparison output; no streaming replay needed |
| RET-CI-001 | Revert helper and tests together only after reviewing guard impact; do not change live retries or optimization settings | Read the resource contract back; preserve the evidence that 24h retry drift previously escaped verification |
| RET-SEC-001 | Retain explicit built-in rule extension; never revert to the owner config that missed generated credentials. Keep only the four exact historical exceptions | Canary detection inside/outside prior exempt path plus HEAD/current scans; no workspace rollback |
| RET-AUDIT-CI-001 | Keep required PySpark/JDK setup, import guard and regression cases together. Do not restore optional skips merely to obtain green CI | Verify dependency failure is explicit and both actual Spark cases run in the pinned CI environment |
| RET-DOC-001 / RET-DOC-002 | Revert individual documentation hunks if an explanation is proven wrong; keep binding-before-deploy and evidence boundaries | No data restoration; independent source/runbook review |

No corrected implementation changes a persistent monetary type, checkpoint path, model training algorithm or stored stream metric. Thus the current branch needs no destructive migration or table restore. If a later deployment has already generated data, first compare actual versions and consumer dependencies; reverting code is not automatically a valid data rollback.

## Implemented money candidate: approval-gated rollback boundary

1. Review the implemented [USD contract and field inventory](docs/MONETARY_MIGRATION.md), then obtain the exact native read-only source profiles/Delta versions and consumer evidence. DECIMAL(12, 2) atomic and DECIMAL(22, 2) aggregate types are explicit; profiles fail on unsupported amounts/currencies/rates rather than assuming live history fits the source-code envelope.
2. Run the read-only dry-run and only an explicitly approved isolated candidate preparation. Conversion of historical DOUBLE does not recover already lost decimal digits; the receipt records observed rounding and comparison differences.
3. Test nulls, negative/invalid amounts, large aggregates, rounding ties, discounts, approved returns and cancellation semantics. Reconcile by transaction, day, product and customer, then both stream paths and every dashboard/App dataset.
4. Prepare an approved consumer switch and rollback window preserving original tables/versions and reader definitions. Keep existing stream checkpoints and a verified replay plan. Do not narrow or overwrite old columns in place without an approved reversible migration.
5. If any reconciliation fails, retain the old consumer contract and investigate. The code preserves partial candidates and receipts without marking them complete. A retry reuses only an identical plan, source versions and exact output contents. Do not delete old history, overwrite a corrupt candidate or reset state. No native preparation or consumer migration was executed or approved by this report.

## Implemented cancellation candidate: preserve v1 until native acceptance

The generated retained-state fixture is Completed `(30-3)=27` plus Cancelled `(15-2)=13`. Preserved active v1 SQL returns 40; the implemented shared v2 candidate returns27. V2 zeros cancelled money and excludes those orders/customers from recognized counts while reporting attempts/cancellations separately. Unknown/null statuses fail. Returned is explicitly pre-refund because the payload lacks approved refund details; taxes are retained separately and excluded from revenue. Do not rebind a legacy `revenue` field to this different named contract without reader approval.

The separate raw-history adapters already invoke identical candidate functions, recompute every historical latest state and reconcile affected-order incremental results. They pin both source UUIDs/versions and reject differing payloads at a tied latest timestamp instead of inventing a lexical business revision order. Native tests must still prove both actual adapters, retained history, checkpoint restarts, Delta partial/lost-ack recovery and actual resource bounds. Preserve event Bronze, histories, checkpoint UUID and offsets. There is no automatic active stream operator replacement.

Rollback retains the old metric projection and the captured source interval under separate reviewed identities until reconciliation is accepted. Revert the consumer definition or staged projection under approval; never drop historical tables, recreate a pipeline or reset checkpoints. The existing test expecting 40 remains evidence of the baseline contract, not a false assertion that cancellation semantics are correct.

For source-only rollback of the candidate implementation, disable its optional invocation and revert related modules/tests/docs together in a new reviewed commit. The batch default `off` and streaming v1 functions remain usable. If isolated candidates were later approved and created, retain their PREPARED/COMPLETE records and original content hashes; stop using an unaccepted candidate without deleting it. The implemented candidate rollback selects an actually recorded earlier head version after content verification, while a separately approved active consumer rollback restores its saved binding/configuration. Both preserve newer source/history records. RET-APP-002 may be reverted only as a reviewed App-source change; doing so restores blank-error behavior, so retain safe HTTP/payload handling unless a concrete compatibility defect is demonstrated.

## Audit metadata and scanner exceptions

The digest-format change is representation-only: every original source hash remains. Removing one of the four verified historical fingerprints can reintroduce the known noncredential alert when that commit is scanned; it cannot erase the historical commit. Keep the exception proof with the fingerprints. Do not expand an exception to a rule or path, ignore a newly flagged location automatically, or rewrite history. A different location or new commit must still be investigated, and the generated canary must continue to be detected. No credential revocation was required because the matched values were verified file digests.

The preceding branch was based on owner main `0c734221742f695b26ae57ed154b6c8db95c640f`. Revert a later approved patch with a new reviewed commit; do not undo the owner merges or force-update their deleted review branch. The audit agent performed no deployment. The observed owner push run skipped deployment, and current deployment flags/native state require separate read-only verification.

## Continuation rollback scope

RET-AUDIT-MONEY-001 is a source-only validation correction. Reverting it restores the demonstrated implicit key coercion and can hide changed identities or multiply customer revenue; retain the guard unless a reviewed contract explicitly permits a different type migration. Old module-bound receipts must not be edited to match new code. Regenerate them and retain old candidates/receipts unchanged. No native historical correction was performed. RET-APP-003/004 can be reverted as a reviewed App-source change, but doing so restores misleading availability/catalog labels; preserve current data, credentials, sharing and resource bindings throughout.

## Owner merge and preserved source equivalence

The preceding branch `audit/2026-12-14-retail-contract-guards` started from the owner’s PR197 merge `0c734221742f695b26ae57ed154b6c8db95c640f`. Its replayed implementation `827cc85582066f3ac8d8b5eb03d3727265f777ec` has exactly the same Git tree as tested `daa8d1cd583aedf1628b1089b536a5fe733a4bb1`; [the commit/tree mapping](docs/audit/2026-12-14/continuation-branch-equivalence.json) preserves the original execution evidence. No source test was repeated for this metadata-only relocation. The audit agent preserved owner history and performed no default-branch merge or native action.

## Executable retained-generation rollback

Save `result["head"]` from each approved `apply_candidate_refresh` or `publish_candidate_release` call. `plan_candidate_rollback(spark, candidate_catalog, kind, saved_prior_head)` is read-only and verifies the same head-table UUID, exact earlier Delta version, a previously published epoch, the immutable release manifest and all retained candidate content. It rejects orphan/unpublished destinations and missing history.

After separate approval, `publish_candidate_release(..., opt_in=True, approval_reference=...)` applies that rollback with a conditional update against the current head. It increases the epoch and selects the earlier immutable release; it does not overwrite/drop a table, delete newer history or change a checkpoint. The highest accepted source frontier remains recorded, so a subsequent normal refresh cannot silently regress input versions. If another writer wins or any verification fails, the old operation cannot take over a newer head. Keep all partial candidates and evidence.

For optional App or dashboard/Genie cutover, retain and restore the exact original environment/source/artifact only under live-change approval. Unsetting the App candidate variable returns to its original code path, but confirm legacy publication/permissions first. Do not claim current live rollback is unnecessary: no audit-agent deployment occurred, while owner actions and native state require independent readback. See [lifecycle examples](docs/CANDIDATE_RELEASE_LIFECYCLE.md#executable-rollback).

## Issue-reconciliation rollback boundaries

`RET-AUDIT-MONEY-002`: keep the shared exact-ratio helper and all candidate batch/stream/App callers together when reviewing a source rollback. Reverting only the helper breaks imports; reverting all callers reintroduces the reproduced one-cent error. Do not overwrite a stored generation or relabel old receipts. If a separately approved native candidate is later published, preserve its source pins, content and head receipt; use the existing fenced retained-generation rollback only after validating the target and obtaining consumer-change approval. Neither active legacy financial tables nor their checkpoints changed in this pass.

`RET-CI-002`: revert the guard, its tests and affected CI guide together only through a reviewed new commit if necessary. This removes environment-spec verification and must be treated as a loss of release protection. It does not require any job recreation, table restoration or checkpoint operation. Keep the rejection evidence and compare actual resource specs before another approved deployment.

The changed module hashes require fresh complete historical receipts even when raw Delta versions are unchanged. Existing immutable releases remain readable historical evidence, and failed/rejected candidates must never be promoted merely to simplify rollback. Native cutover/rollback was not executed.

## Current UTC and helper rollback boundaries

Revert timestamp reader/writer changes together through a reviewed new Git commit if an implementation regression is demonstrated. Preserve the aware-UTC boundary within each corresponding writer/reader pair until an alternative is verified. A code revert does not justify bulk shifting any stored timestamps, resetting a checkpoint, replaying unrestricted inputs or replacing historical candidate evidence. Determine the actual prior runtime/source interval before proposing an approved metadata repair.

For the monetary correction, revert the shared helper and candidate/App callers together only if required; retain old and new immutable release manifests. Reader rollback must select a previously verified retained release using the existing fenced rollback procedure and preserve the high-water source frontier. Neither reverting code nor changing an optional reader constitutes permission to rewrite original financial tables.

Release-environment and malformed-schedule guards are source-only helpers. An intentional guard exception requires reviewed evidence and normal approval; rollback must not silently certify a changed environment or mislabel an unknown schedule as successful. No schedule/resource/binding, permission or data rollback was performed in this audit.

## Audit artifact recovery

The evidence-format correction changes audit records only. No data, checkpoint, job, model, application or consumer rollback is required. Preserve the failed PR201 and its original artifacts as historical evidence; restore evidence through a new reviewed commit if needed, using separate path/digest fields so the original scanner trigger is not reintroduced. Do not force-push, rewrite old history or weaken the secret scanner.
