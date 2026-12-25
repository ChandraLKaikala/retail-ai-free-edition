# Candidate financial readers

Candidate App monetary means use the shared exact-cent quotient/remainder contract in `retail_monetary_contract.py`; they do not round a six-decimal AVG result a second time. Revenue/AOV retain the published batch refund basis, while streaming keeps its distinct pre-refund basis. See [precision and historical refresh](MONETARY_MIGRATION.md#precision-rounding-and-rejected-inputs) for the reproduced boundary and migration requirements.

The isolated release lifecycle now has executable reader adapters. They solve
the remaining reader-routing gap for RET-MONEY-001 and RET-STREAM-002 without
changing the current App, dashboard, Genie space, physical financial tables or
AvailableNow checkpoint. The default App has no candidate catalog configured.

## What, why and how

`retail_candidate_consumers.py` reuses the release resolver through a bounded
SQL transport, so an App does not need a Spark driver. It verifies the singleton
release head, immutable manifest, preparation/completion markers and every
output's Delta UUID/version. Before returning data it resolves the same release
again. This catches both a concurrent publication and a table recreated at the
same name. All financial queries read `VERSION AS OF` the approved output pin.
Advancing raw Bronze does not invalidate an already published release.

The candidate App reads money aggregates as SQL DECIMAL and receives decimal
strings from the Statement Execution API. Its display uses the existing exact
decimal renderer. SQL text comes only from validated release bindings and fixed
query templates; chat text never becomes SQL. The existing service identity,
warehouse binding, result limits, concurrency limit and error redaction apply.
Candidate mode does not reuse the legacy metrics cache. Native metadata-query
cost must be measured before enabling it; no latency or quota improvement is
claimed from the offline tests.

Financial data and operational/model data have separate publication identities.
The App labels the selected financial release. Quality and model metrics keep
their existing sources and authorization checks. If candidate metadata is
invalid or unavailable, candidate financial queries fail closed; there is no
fallback to the legacy money definition.

## Prepare reviewable assets

After authorized native candidate publication, resolve each kind using the same
reviewed source and save the exact returned JSON:

```python
from retail_candidate_release import resolve_candidate_release

money = resolve_candidate_release(spark, candidate_catalog, "money")
stream = resolve_candidate_release(spark, candidate_catalog, "stream")
```

For a notebook consumer, use the returned version-pinned `bindings`, perform
bounded actions, then resolve again and require equality before accepting the
results. Do not render a successful result after an identity/fence failure.
These calls do not grant permission to create or publish candidate resources.

Render a **new local review directory**:

```bash
python scripts/prepare_candidate_consumers.py \
  --money-resolution /approved/evidence/money-resolution.json \
  --stream-resolution /approved/evidence/stream-resolution.json \
  --output /review/new-candidate-reader-artifacts
```

The App release metadata adapter requires consistent column identities and Delta versions within signed 64-bit bounds.

The offline renderer requires regular JSON evidence files within its byte limit. Duplicate keys and nonfinite numeric values reject the input before it creates the review directory.

The renderer creates a dashboard definition, Genie definition, exact binding
file, an App source package, a proposed environment file and SHA-256 evidence.
It refuses an existing output directory. It performs no deployment, SQL,
permission changes or native verification. Its structural validation does not
establish that supplied JSON came from a real workspace execution.

The dashboard preserves all unrelated datasets and visualizations. Customer
money reads the decimal release. Streaming charts use the explicit
`pre_refund_revenue` and `recognized_order_count` fields, with revised visual
bindings and visible pre-refund/latest-state labels. They describe triggered
snapshots, not continuous live processing. Returned orders follow the existing
non-Cancelled recognition rule; approved refunds are absent from event payloads
and must not be inferred. Genie attaches the immutable decimal daily-sales
table by name; its example SQL uses the recorded version. Instructions request
the same version clause for generated financial SQL, but instructions do not
enforce it. Native benchmark review and effective read-only permissions are
required. Anomaly/quality questions retain their separate existing data.

## Approval and cutover

Before any reader change, require native historical reconciliation, a successful
next-source-version refresh, interruption/retry/rollback tests, exact source
digests, resource bindings and effective read-only grants. Verify current Free
Edition metadata/data query cost and confirm every pinned version remains
retained. Re-run App interactions and dashboard/Genie benchmark queries against
the proposed native assets. No such live evidence is asserted by the renderer.

For an approved App deployment use the generated package and explicitly set
`RETAIL_MONEY_CANDIDATE_CATALOG=retail_demo_candidate_<approved_suffix>` alongside
the existing `RETAIL_CATALOG` and `DATABRICKS_WAREHOUSE_ID`. Do not change live
credentials or sharing permissions. The App follows the selected money head
on its next request. An empty, initial, corrupt or missing head is unavailable.

Dashboard SQL and Genie example SQL pin a particular release version; Genie's
attached table name identifies that release but does not enforce time travel
on arbitrary generated SQL. These assets do not follow a new head. Updating an existing managed asset
requires a fresh export, review and separate publishing approval. Preserve its
previous definition, publication identity and sharing scope. Do not create a
duplicate live dashboard or Genie space as a shortcut.

## Rollback

Record the exact previous App configuration/source, dashboard definition and
Genie definition before cutover. Restoring those reader artifacts or removing
the optional App candidate environment variable requires the same explicit live
approval. Restore legacy readers only after confirming their retained tables
and publication are valid. Within candidate mode use the release rollback plan
to select a previously published immutable generation; it never restores or
deletes source data. Keep old outputs, release manifests, Delta history and
checkpoints available through native acceptance and the approved retention
window. No automatic DROP, VACUUM, full refresh or checkpoint operation exists
in the consumer renderer.

## Evidence limits

`tests/test_candidate_consumers.py` executes the actual shared resolver through
an SDK-shaped fake SQL transport, actual App functions with Flask/SDK service
doubles, and the real offline artifact renderer. It tests corruption, duplicate
heads, expired evidence, source advancement, response fencing, exact decimal
strings, SQL restrictions, disabled defaults and create-only export. These are
local generated protocol tests, not native Delta concurrency, browser layout,
effective permission or live asset evidence.

For the separate legacy score-reader preparation command, require a single exact scoring generation. When filling missing or blank lineage, match the legacy segment timestamp as well as the customer, cluster and model run. The operator command refuses partial SQL results or a mismatched statement receipt and cancels a still-pending receipt after the polling budget. Run it only in the already approved maintenance window for the selected catalog.

The offline renderer checks the exact reviewed customer and minute-sales projections before changing them, including any joins or filters. A revised source query requires review. The two rendered datasets use their respective pinned catalog and schema as defaults. The Genie draft must include the reviewed daily-sales example exactly once before the renderer substitutes its pinned relation. Exported binding values retain JSON types, so a Boolean cannot stand in for a Delta version. Local fixtures exercise the renderer without publishing a dashboard or modifying the Genie space.
