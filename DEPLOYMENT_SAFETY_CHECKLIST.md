# Retail AI deployment safety checklist — December 14, 2026

**Current issue-reconciliation source:** `0b98050a86de137522fd426c0621cd384c5082c7` on `audit/2026-12-14-retail-evidence-reconciliation`, based on verified main `b7c7b95503a6b405ef007a16ff1ab51f6ccf6eef`. Tested local source `624e630d2bbb2ecf64b26dd54ad25eece42080da` has the identical complete Git tree. [Exact commands, source digests and preserved failures](docs/audit/2026-12-14/issue-reconciliation-validation.json) bind the current correction phases. [All 60 current Retail requirements](docs/audit/2026-12-14/issue-requirements.json), [all 153 overlapping historical annex identifiers](docs/audit/2026-12-14/issue-historical-annex.json) and [9 extra standalone legacy requirements](docs/audit/2026-12-14/issue-legacy-requirements.json) are individually accounted for. These inventories are separate namespaces and are not additive defect counts. Databricks access remains `DISABLED_BY_ADMIN / NOT_AVAILABLE`; no live Databricks resource was accessed or changed. Older lifecycle and continuation sections retain their historical evidence scope.

**Evidence-format follow-up:** [PR201](https://github.com/ChandraLKaikala/retail-ai-free-edition/pull/201) failed before tests because the credential scanner matched a verified source-file digest in an audit mapping. The replacement evidence uses separate path and digest fields, preserving every digest and requirement; no credential was exposed, no scanner rule or ignore entry changed, and the failed branch history remains intact. [The preserved failure and proof](docs/audit/2026-12-14/issue-reconciliation-validation.json) are separate from the required exact replacement-head CI result.

**Historical lifecycle source:** `6417f06690a96fc033fb5f35f587ec8fb051ffd2` on `audit/2026-12-14-retail-financial-lifecycle`. Tested local `2eadd89d830da0edecafc6e25c0738004f1681fb` has the identical source tree; owner main `ec5885853c8448c8d289a0f36bf7d65d154305ea` preserves the previous audit tree. [Exact source, test and review receipts](docs/audit/2026-12-14/lifecycle-validation.json) bind this phase. The final complete review-head CI result is supplied by the publication record, not asserted from older results.

**Deployment is BLOCKED pending live verification and explicit approval.** This audit authorized branch corrections and offline tests, not deployment. Initial correction commit: `5c10768f5b9c170ffa8e179d011611b39c2a79c7`; preceding continuation implementation: `827cc85582066f3ac8d8b5eb03d3727265f777ec`. No resource YAML, existing IDs, schedules, checkpoint path, active data schema or live permission was changed.

## Preserve this source/historical contract

| Asset / constraint | Recorded value | Evidence level |
| --- | --- | --- |
| Default/review branches | `main` / `audit/2026-12-14-retail-evidence-reconciliation` | Git verified; baseline `81aa33572209a1119f5e50853b2259682cdba29a` |
| Active target | `free`; catalog `workspace`; UNPAUSED | Current repository; historical free-target deploy log |
| Isolated default target | `dev`; catalog `retail_demo_dev`; PAUSED | Current YAML and local guards; actual resources unknown |
| Existing job | `811838708955398`; `retail_ai_e2e_job` | Repository/documented history; current API readback BLOCKED |
| Existing pipeline | `1db25312-b953-48a5-8a4f-93911b371c9d`; `retail_ai_realtime_pipeline` | Repository/documented history; current API readback BLOCKED |
| Daily schedule | `0 0 22 * * ?`, `America/Chicago` | Current YAML; preserves 22:00 local time across DST |
| Workflow topology | Eight sequential notebook tasks; max concurrent runs 1; 3,600s job timeout | YAML/source tests; current live topology BLOCKED |
| Current stream checkpoint | `/Volumes/{CAT}/retail_monitoring/retail_ai_files/checkpoints/orders_available_now_v4` | Source only; never reset, relocate or delete |
| Bundle root | `/Workspace/Users/${workspace.current_user.userName}/.bundle/retail_ai_free_edition/${bundle.target}` | Current YAML; principal-dependent identity must match bound deployment |
| Draft dashboard | `01f1f3f5de841caaa89e51a2e31acf82` | Historical/documented; excluded from bundle, live status BLOCKED |
| App | `retail-ai-platform` | Separately managed; optional deploy defaults false |
| Warehouse, Genie and effective grants | Existing external identities; no new identity inferred | BLOCKED; inspect read-only before any approved update |

Historical CI run [49036308406](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/49036308406) records a December 12 free-target deployment at `e40c6c1f37440451afaeb2a6b3072d0c14acb9bb` and resource-verification messages. This is not fresh live verification or workload acceptance. Baseline CI success with deployment skipped does not establish that baseline source is deployed. See [root receipts](docs/audit/2026-12-14/root-receipts.json).

## Required before approving any deployment

- [x] Isolated review branch and exact tested implementation identified; full baseline coverage recorded.
- [x] Twenty direct corrections and two versioned candidate implementations are reviewable; native preparation and consumer migrations remain explicitly approval-gated.
- [x] Existing resource files and checkpoint identities unchanged; no audit-agent merge/deploy or permission action performed. Owner independently merged PR194.
- [x] Composed offline bundle schema and local release/schedule guards pass.
- [x] Independent source/workflow review and required local Spark regressions pass; the initial failed secret scan is retained and narrowly resolved.
- [ ] Require remote validation on this exact new review revision. Verified baseline main b7c7b955 passed 528 cases with no skipped tests; historical early skipped-module/scanner failures do not describe that baseline, and its success does not certify the new source.
- [ ] Read current main-push deployment variables and protected-environment policy. The observed owner run49261486048 explicitly skipped deploy; that does not establish the current settings or future push behavior.
- [ ] Read current job, pipeline, schedule, task dependencies and bound deployment state with authorized credentials.
- [ ] Reconcile actual deployed notebook/module digests to a Git tree. Inspect live status and historical table/checkpoint versions without reading or printing unnecessary customer-level content.
- [ ] Validate `free` with actual Databricks auth; save the exact native plan. Reject deletes, replacement IDs, unapproved creates, a ninth task, schedule/timezone drift or principal/root-path changes.
- [ ] Confirm ownership before binding. If adopting an existing resource, approved binding must precede deployment; never deploy first and bind afterward. Do not bind another deployment's state.
- [ ] Verify default `dev` remains paused and points only to isolated `retail_demo_*` data and independent state. Do not run it against `workspace` by overriding defaults.
- [ ] Measure shared Free Edition constraints: five concurrent tasks/account, one active pipeline/type, one warehouse; inspect other project schedules and observed durations. Cross-repository GitHub concurrency does not coordinate workspace usage.
- [ ] Verify Apps/warehouse resource bindings, service-principal least privilege, dashboard/Genie sharing and retained/pinned generations read-only. Any changes need separate approval.
- [ ] Run native acceptance in an explicitly authorized isolated synthetic namespace; preserve current checkpoints and historical consumers.
- [ ] Obtain approval for the exact reviewed source/plan before deploying. Do not run smoke jobs or optional App deployment merely because source deployment was approved.
- [ ] Read resources back after an approved deploy and compare exact IDs, schedule, task/retry contract and source digests; then run only separately authorized workload checks.

## Migration and operational risks

`RET-MONEY-001` and `RET-STREAM-002` now have executable versioned contracts, source-bound dry-runs and isolated candidate preparation tooling. They remain **IMPLEMENTED — NATIVE VERIFICATION REQUIRED**, not completed live migrations. Read [money](docs/MONETARY_MIGRATION.md) and [stream](docs/RETAIL_REALTIME_PARITY.md) procedures. The active batch default is `money_migration_mode=off`; active streaming functions/sinks/checkpoints remain v1. Stream candidates explicitly expose pre-refund measures and separate attempts/recognized counts, so existing dashboard fields must not be silently rebound.

Before approving candidate execution, choose an already authorized `retail_demo_candidate_<suffix>` catalog distinct from every source catalog, record the exact code/module digests and source UUIDs/Delta versions, verify the current UTC session, and review the immutable plan and all expected output schemas/content hashes. Default planning has zero persistent DDL/writes. Preparation requires a separate approval reference plus `opt_in=True`. Its full historical scans/sorts, comparison queries and digest iteration must fit measured native quotas; no daily-job cost claim is inferred from local tests.

Before any reader migration, demonstrate native timestamp/Decimal behavior, both stream adapters over equivalent retained inputs, historical/incremental parity, source/published generation consistency, Delta-only output readback, retry/lost-acknowledgement/partial-failure/concurrency behavior and strict candidate verification. Keep all original tables/versions/checkpoints and preserve historical/pinned dashboard consumers. A COMPLETE marker alone is insufficient; the strict verifier checks all contents against the approved receipt. A changed source head requires a fresh reviewed plan. No helper changes consumers, resources or retention automatically.

The supplier fix affects explicitly expanded synthetic batches. For a previously CURATED expanded fixture, obtain separate native execution approval, then run notebook 01 with the original isolated `catalog=retail_demo_<name>`, original `business_date`, `scenario_profile=expanded_v1`, original recorded `scenario_revision`, `catch_up=false`, and `reconcile_batch=true`; run 02 then 03 with the same catalog. This reopens the existing receipt and replays the same deterministic payload before supplier refresh and quality publication. Verify resulting supplier/product reconciliation. This audit performed no live repair. It must not trigger an unreviewed full rewrite of live tables. Invalid quality-rule severity now fails closed; review metadata rather than weakening the gate.

The reader guard uses the existing cooperative publication marker and bounded materialization. It does not provide an atomic multitable snapshot against unrestricted manual writers. Native concurrency checks must confirm the deployed operation model. Results notebook diagnostics now return bounded latest logs, and product App responses rename a misleading display alias to `net_revenue`; review any external client assuming the old key.

Keep VACUUM opt-in and at the existing 168h retention or a longer approved value. Do not invoke maintenance during audit acceptance. Table compaction, retention, history cleanup, full refresh, checkpoint repair, model promotion and sharing changes require the appropriate independent authorization. No such work occurred here.

## Concurrent main update

Owner merge commit `3c4558e2e5ca2a344165790acd441824ec3a1bc6` is dated December 14 at 04:01:32 America/Chicago. The earlier security review followed main `e22623c86a0c0313a4fd98fa52a8dcf91190dc43`; the current branch follows the later owner merge recorded below. Default branch and remote refs were not modified by the audit agent. All owner changes are retained; the added scanner file is corrected in place. Verify current flags/bindings and actual deployed source before approving any new deployment.

## Continuation prerequisites

The schema/coercion correction changes only optional monetary validation. Regenerate any previously reviewed money dry-run receipt because its module hash no longer matches; investigate any newly rejected key/non-money type mismatch instead of adding a coercive cast. An intended type migration requires a separate explicit contract. Keep all existing sources, immutable candidates and evidence. The two App rendering fixes require a separately approved deployment of the existing App; no new resource or permission is required by the source change. Final exact-head CI/security results and native validation remain separate gates.

## Owner merge and preserved source equivalence

The preceding branch `audit/2026-12-14-retail-contract-guards` started from the owner’s PR197 merge `0c734221742f695b26ae57ed154b6c8db95c640f`. Its replayed implementation `827cc85582066f3ac8d8b5eb03d3727265f777ec` has exactly the same Git tree as tested `daa8d1cd583aedf1628b1089b536a5fe733a4bb1`; [the commit/tree mapping](docs/audit/2026-12-14/continuation-branch-equivalence.json) preserves the original execution evidence. No source test was repeated for this metadata-only relocation. The owner push CI was still running at this observation, so its deployment outcome and current native state remain unverified. The audit agent preserved owner history and performed no default-branch merge or native action.

## Candidate lifecycle prerequisites and unchanged deployment defaults

The repository lifecycle is now executable; see [exact procedures](docs/CANDIDATE_RELEASE_LIFECYCLE.md). Before enabling it, verify the already authorized isolated catalog, native source IDs/versions, completed legacy publication, both aligned raw stream histories, reviewed comparison differences, exact code/runtime, source/target permissions, retained Delta history and measured cost. No candidate catalog, resource or job is automatically created. The optional runner is not added to the eight-task bundle.

A release publishes only after PREPARED/COMPLETE and every persisted output pass approved-content checks. One conditional Delta head update selects the complete immutable generation. Normal release source versions cannot regress; historical rollback requires an earlier recorded head version and keeps the maximum accepted frontier. Native acceptance must test actual concurrent writers, interrupted CTAS, lost acknowledgements, source advancement/replacement and historical reads before approving an operating cadence.

The proposed App package/configuration and dashboard/Genie files are local review artifacts. They do not deploy, rebind a resource, publish a dashboard, alter sharing or change credentials. Candidate App mode defaults off and has no legacy financial fallback. Real warehouse Decimal rendering, App authentication, metadata-query cost and Genie benchmark answers remain approval/runtime gates. Capture original consumer definitions and the exact successful head receipt before a later approved cutover.

## Additional prerequisites from issue reconciliation

- [x] New monetary rounding and environment guard corrections are isolated in the review branch; active eight-task resource YAML, schedule and checkpoint sources match the verified baseline byte-for-byte.
- [x] Saved/live generated payload checks now compare the complete environment specification and references, beyond matching `environment_key`.
- [x] Old money/stream module receipts cannot be reused as no-change acceptance after the exact-average correction.
- [ ] Obtain fresh native full-history dry-runs and independently compare every monetary candidate, both streaming paths, incremental late/revised events and all intended consumers. Preserve every old generation.
- [ ] Review the actual bound free-target plan and environment dependencies/runtime after authorized access returns. Source guard success is not authenticated bundle validation.
- [ ] Obtain explicit approval for isolated native resource execution, historical migration and consumer cutover separately from repository review. No existing resource may be duplicated or rebound implicitly.

R26's conditional retraining trigger and R38's effective App grants are documented blockers in the sixty-row requirement map. No schedule, dependency/runtime setting, credential or sharing change is bundled with this correction.

## Current UTC and historical-reconciliation prerequisites

The new UTC corrections retain existing timestamp schemas and resource identities. Before any approved deployment, compare exact notebook/source digests against the reviewed source and retain a concrete bound-free saved plan. Verify job 811838708955398, pipeline 1db25312-b953-48a5-8a4f-93911b371c9d, eight tasks and 22:00 America/Chicago against current read-only workspace evidence; they remain documented identifiers here. Dev isolation, the existing AvailableNow checkpoint path and all physical history remain preserved in source.

A current monetary or stream reconciliation receipt must bind the corrected module hashes, complete retained source history and exact UTC interval. Do not reuse a no-change receipt or cut over only new batches. Existing historical timestamps are not automatically shifted or repaired: inspect their actual originating runtime timezone, raw/source instants, downstream consumers and retained history first. Any resulting historical mutation, native candidate execution, deployment, consumer cutover or permission change requires separate approval.

The read-only schedule helper now reports unknown malformed schedule metadata while retaining observed failure history. It does not authorize a schedule change. Effective App grants, protected deployment policy, actual serverless resources, shared quotas and native plans remain separately blocked until access is restored.

### Operator checks for the saved plan and readback

A second resource key of the same kind cannot claim a protected binding. The saved job and live readback must match the target execution identity, triggers, continuous mode, task enablement and job/task notification destinations. Empty notification lists and reordered recipients are equivalent. An extra null task type, an error response or an incomplete page prevents acceptance. Schedule history rejects terminal durations longer than the elapsed interval.

The retained Retail plan passed a local replay of these checks. That replay does not establish live state or authorize deployment. Use a current reviewed plan for a release.

Before live readback, verify the bundle summary assigns each protected identity to exactly its expected key. The read-only Jobs authentication probe rejects oversized job IDs, conflicting error responses and malformed pagination evidence. Local checks use synthetic transport fixtures and a retained plan. Live authentication and deployment remain separate stages.
