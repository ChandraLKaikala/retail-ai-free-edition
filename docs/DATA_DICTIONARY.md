# Retail AI data dictionary

The scheduled Free Edition target uses generated retail data in the `workspace`
catalog. The daily 10 p.m. America/Chicago job uses its UTC start date for the
ingestion business date. The schedule, committed input coverage, and scoring
cutoff are measured separately.

| Dataset | Row grain and identity | Freshness and lineage |
| --- | --- | --- |
| `retail_monitoring.ingestion_manifest` | One ingestion batch per `batch_id`. | A batch receipt ties dates and expected rows to persisted processing state. Read it before replaying a date. |
| `retail_bronze.orders` | One source order per `order_id`. | The source row carries batch and run identity. Late corrections can touch previously published dates. |
| `retail_silver.fact_orders`, `fact_order_items`, `fact_payments` | One valid order, item, or payment per corresponding source ID. | Incremental curation uses affected keys. Net revenue accounts for approved returns and excludes cancelled orders. |
| `retail_gold.daily_sales_summary` | One aggregated row per order date and channel. | Uses curated Silver orders. The run reconciles changed groups before validating the new publication. |
| `retail_monitoring.curation_publication` | One state record for the `retail_silver_gold` dataset group. | The quality gate publishes the transformation revision, publication identity, and exact candidate batch membership. This marker does not store input Delta versions; scoring and forecast receipts record their own pinned versions. A pending attempt and a published version describe different states. |
| `retail_ml.churn_predictions` | One row per eligible customer in the current committed scoring generation. | Carries scoring run ID, model version and run, feature cutoff, upstream curation publication, and input Delta versions. Current-score views derive from this table. |
| `retail_ml.verified_releases` | One verified set of model artifacts per UTC release week. | The score task can use an earlier verified set when the current one cannot be verified. Scoring lineage records the set actually loaded. |
| `retail_ml.churn_monitor_sample` and `model_monitor_history` | Selected customer scores by cutoff and version, with monitoring summaries by version and cutoff. | Outcomes become eligible after 30 subsequent covered days. Unknown outcomes remain null. Delayed labels update prior cohorts without changing their original predictions. |
| `retail_ml.scoring_feature_profiles` | Feature quantiles grouped by scoring generation and model lineage. | A missing tenure distribution can reflect an older model that did not use that feature. Check the recorded cutoff and version before comparing distributions. |

Read the [architecture and notebook guide](../RetailAI_EndToEnd_Lakehouse/README.md),
[publication implementation](../RetailAI_EndToEnd_Lakehouse/retail_publication.py)
and [table growth review](TABLE_GROWTH_REVIEW.md) for recovery and operational use.
