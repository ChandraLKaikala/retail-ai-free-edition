# Retail AI on Databricks Free Edition

This synthetic retail lakehouse demonstrates incremental ingestion and curation,
data quality, MLflow training and scoring, and Structured Streaming.

The existing **Retail AI end-to-end job** runs at 10:00 p.m. America/Chicago.
Its eight tasks run setup, Bronze ingestion, Silver and Gold curation, data
quality, ML, AvailableNow streaming, runtime validation, and maintenance. The
core job uses serverless compute and its existing checkpoint. The separate
Lakeflow pipeline, Genie space, dashboard, and Databricks App have their own
operating and verification steps.

| Start here | What to find |
| --- | --- |
| [Project guide](RetailAI_EndToEnd_Lakehouse/README.md) | Notebook execution order, synthetic inputs, incremental recovery, and ML behavior |
| [Databricks CI/CD](docs/DATABRICKS_CI_CD.md) | GitHub checks, the protected `databricks-free` environment, the `free` bundle target, and rollout verification |
| [Demo walkthrough](docs/DEMO_WALKTHROUGH.md) | Core outputs, dashboard, Genie, and optional App entry points |
| [Data dictionary](docs/DATA_DICTIONARY.md) | Dataset grains, keys, refresh, and model lineage |
| [Streaming parity](docs/RETAIL_REALTIME_PARITY.md) | Compare AvailableNow and Lakeflow on the same closed interval |
| [Monetary migration](docs/MONETARY_MIGRATION.md) | USD Decimal v2 inventory, read-only historical comparison, isolated preparation and approved reader migration |
| [Release bundle](databricks.yml) | Target settings and the existing resource definitions |

The availability of new runs, the App, and SQL validation depends on the
workspace’s Free Edition allowance. Use the CI/CD guide and the workflow’s
`status` operation to check the schedule and recent verified results.

The optional Decimal and status-aware streaming candidates are implemented for
isolated validation. Existing tables, checkpoints and consumer bindings retain
their current contracts. Native historical reconciliation and separate approval
are required before candidate preparation or a live reader cutover; local tests
do not establish that either migration has occurred.
