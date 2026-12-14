# Retail AI rollback plan — December 14, 2026

## Present state

Only review-branch source and audit artifacts changed. Correction commit is `5c10768f5b9c170ffa8e179d011611b39c2a79c7`, based on `81aa33572209a1119f5e50853b2259682cdba29a`. No live rollback is needed because no workspace deployment or data modification occurred. A source rollback must be a reviewed new revert commit, not a force push or history rewrite. Preserve the audit evidence and baseline references even if a correction is reverted.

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
| RET-DOC-001 / RET-DOC-002 | Revert individual documentation hunks if an explanation is proven wrong; keep binding-before-deploy and evidence boundaries | No data restoration; independent source/runbook review |

No corrected implementation changes a persistent monetary type, checkpoint path, model training algorithm or stored stream metric. Thus the current branch needs no destructive migration or table restore. If a later deployment has already generated data, first compare actual versions and consumer dependencies; reverting code is not automatically a valid data rollback.

## Withheld money migration: concrete safe proposal

1. With read-only access, inventory monetary columns, observed bounds, currencies/scale, overflow exposure, downstream schemas, Delta versions and time-travel consumers. Select an explicit DECIMAL precision/scale and rounding rule; do not assume `DECIMAL(18,2)` fits every aggregate.
2. In an authorized isolated namespace, derive exact-decimal staged projections from retained source values. A cast of historical DOUBLE does not recover decimal digits that were already lost; quantify that limitation and require the owner's accepted reconciliation policy.
3. Test nulls, negative/invalid amounts, large aggregates, rounding ties, discounts, approved returns and cancellation semantics. Reconcile by transaction, day, product and customer, then both stream paths and every dashboard/App dataset.
4. Prepare an approved consumer switch and rollback window preserving original tables/versions and reader definitions. Keep existing stream checkpoints and a verified replay plan. Do not narrow or overwrite old columns in place without an approved reversible migration.
5. If any reconciliation fails, retain the old consumer contract and investigate. Do not delete old history or reset state. This proposal is not executed or approved by this report.

## Withheld cancellation correction: concrete safe proposal

The generated retained-state fixture is Completed `(30-3)=27` plus Cancelled `(15-2)=13`. Current shared stream SQL returns 40; the batch recognized-sales contract returns 27. Change the shared helper only after approving the business rule: cancelled current orders have zero recognized revenue and are excluded from recognized-order counts, while source attempts/events retain their distinct meanings. Verify null/unknown status policy explicitly; do not invent return or tax concepts absent from this stream model.

Apply identical semantics to AvailableNow Silver/current-state and Gold minute/channel summaries and to the managed Lakeflow materialized aggregate. Derive corrections from retained latest event identity, including old and new minute/channel groups for moved/revised orders. Reconcile all historical affected groups before switching consumers so that old and new outputs do not mix definitions. Preserve event Bronze, histories, checkpoint UUID and offsets. Native tests must cover duplicate event replay, conflicting payload, completed→cancelled→revised events, equal-time tie breaks, late files, interrupted writes and replay after lost acknowledgements.

Rollback retains the old metric projection and the captured source interval under separate reviewed identities until reconciliation is accepted. Revert the consumer definition or staged projection under approval; never drop historical tables, recreate a pipeline or reset checkpoints. The existing test expecting 40 remains evidence of the baseline contract, not a false assertion that cancellation semantics are correct.
