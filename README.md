# Retail AI on Databricks Free Edition

Open Food Facts Open Prices provides community-reported grocery prices worldwide.
The [historical dataset](public_data/HISTORY.md) uses the daily bulk export, and
the [recent prices dashboard](public_data/README.md) uses a rolling sample.
[Public dataset](https://huggingface.co/datasets/openfoodfacts/open-prices) ·
[Direct Parquet download](https://huggingface.co/datasets/openfoodfacts/open-prices/resolve/main/prices.parquet) ·
[Open Prices API](https://prices.openfoodfacts.org/api/v1/prices)

The synthetic retail lakehouse demonstrates incremental ingestion and curation,
data quality, MLflow training and scoring, and Structured Streaming.

The existing **Retail AI end-to-end job** runs at 10:00 p.m. America/Chicago.
Its eight tasks run setup, Bronze ingestion, Silver and Gold curation, data
quality, ML, AvailableNow streaming, runtime validation, and maintenance. The
core job uses serverless compute and its existing checkpoint. The separate
Lakeflow pipeline, Genie space, dashboard, and Databricks App have their own
operating and verification steps.

The [streaming maintenance checks](RetailAI_EndToEnd_Lakehouse/README.md#maintenance--delta-optimize-and-vacuum)
reject reused invocation IDs and ambiguous retries across checkpoint generations.

The 3,600-second job deadline caps the entire run. Individual timeouts add up
to 5,820 seconds on the sequential path, or 10,740 seconds with configured
retries. The job can time out before those attempts finish. Deployment checks
reject increases above the reviewed deadline or retry path. Serverless can
manage additional retries within the deadline. Five successful periodic runs
on December 13–17, 2026 UTC took 426–516 seconds, so the existing cap remains
in place. These observations do not guarantee future runtime.

| Start here | What to find |
| --- | --- |
| [Project guide](RetailAI_EndToEnd_Lakehouse/README.md) | Notebook execution order, synthetic inputs, incremental recovery, and ML behavior |
| [Databricks CI/CD](docs/DATABRICKS_CI_CD.md) | GitHub checks, the protected `databricks-free` environment, the `free` bundle target, and rollout verification |
| [Demo walkthrough](docs/DEMO_WALKTHROUGH.md) | Core outputs, dashboard, Genie, and optional App entry points |
| [Data dictionary](docs/DATA_DICTIONARY.md) | Dataset grains, keys, refresh, and model lineage |
| [Streaming parity](docs/RETAIL_REALTIME_PARITY.md) | Compare AvailableNow and Lakeflow on the same closed interval |
| [Interrupted interactive starts](RetailAI_EndToEnd_Lakehouse/README.md#interrupted-interactive-starts) | Review a stopped manual AvailableNow invocation before any receipt repair |
| [Monetary migration](docs/MONETARY_MIGRATION.md) | USD Decimal v2 inventory, read-only historical comparison, isolated preparation and approved reader migration |
| [Candidate readers](docs/CANDIDATE_CONSUMERS.md) | Version-pinned App readers and review-only dashboard/Genie migration artifacts |
| [Release bundle](databricks.yml) | Target settings and the existing resource definitions |

The availability of new runs, the App, and SQL validation depends on the
workspace’s Free Edition allowance. Use the CI/CD guide and the workflow’s
`status` operation to check the schedule and recent verified results.

The optional Decimal and status-aware streaming candidates are implemented for
isolated validation. Existing tables, checkpoints and consumer bindings retain
their current contracts. Native historical reconciliation and separate approval
are required before candidate preparation or a live reader cutover; local tests
do not establish that either migration has occurred.

The isolated release lifecycle now includes repeated refresh, conditional
publication, retained-generation rollback and optional financial readers.
These operations are absent from the scheduled eight-task workflow. The App's
candidate mode is disabled by default; native acceptance and explicit approval
remain prerequisites for activating any migration or live reader change.

Candidate monetary averages use exact cent totals and integral counts so they
round once at the published cent boundary. The [monetary guide](docs/MONETARY_MIGRATION.md)
records the corrected average calculation and historical comparison procedure.

The Free Edition compatibility tests scan Python and SQL in the runtime sources, extensions, scripts, synthetic fixtures and public data adapters. Driver collection and cross joins are flagged for review of their input bounds.
