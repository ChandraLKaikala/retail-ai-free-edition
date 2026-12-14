# Retail AI deployment safety checklist — December 14, 2026

**Deployment is BLOCKED pending live verification and explicit approval.** This audit authorized branch corrections and offline tests, not deployment. Correction commit: `5c10768f5b9c170ffa8e179d011611b39c2a79c7`. No resource YAML, existing IDs, schedules, checkpoint path, data schema or live permission was changed.

## Preserve this source/historical contract

| Asset / constraint | Recorded value | Evidence level |
| --- | --- | --- |
| Default/review branches | `main` / `audit/2026-12-14-retail-ai` | Git verified; baseline `81aa33572209a1119f5e50853b2259682cdba29a` |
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
- [x] Twelve safe corrections and regression evidence are reviewable; two historical migrations are explicitly withheld.
- [x] Existing resource files and checkpoint identities unchanged; no merge/deploy or permission action performed.
- [x] Composed offline bundle schema and local release/schedule guards pass.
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

`RET-MONEY-001` and `RET-STREAM-002` require separate design approval. Do not change only future monetary types or cancellation calculations and leave historical tables mixed. Select precision/rounding/overflow behavior from observed bounds, reconcile retained history in staged projections, compare both stream paths and batch business metrics, verify all readers, and preserve original versions. Existing checkpoints must remain intact.

The supplier fix affects explicitly expanded synthetic batches. An already CURATED isolated expanded batch may need an authorized same-batch reconciliation because normal replay correctly skips completed receipts. It must not trigger an unreviewed full rewrite of live tables. Invalid quality-rule severity now fails closed; review metadata rather than weakening the gate.

The reader guard uses the existing cooperative publication marker and bounded materialization. It does not provide an atomic multitable snapshot against unrestricted manual writers. Native concurrency checks must confirm the deployed operation model. Results notebook diagnostics now return bounded latest logs, and product App responses rename a misleading display alias to `net_revenue`; review any external client assuming the old key.

Keep VACUUM opt-in and at the existing 168h retention or a longer approved value. Do not invoke maintenance during audit acceptance. Table compaction, retention, history cleanup, full refresh, checkpoint repair, model promotion and sharing changes require the appropriate independent authorization. No such work occurred here.
