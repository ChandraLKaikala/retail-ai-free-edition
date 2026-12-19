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
| `retail_gold.model_monitoring` | One current summary per scoring run, including `scoring_run_id`. | The task checks this summary against the published score count, cutoff, registered version and training run before reporting success. |
| `retail_ml.verified_releases` | One verified set of model artifacts per UTC release week. | The score task can use an earlier verified set when the current one cannot be verified. Scoring lineage records the set actually loaded. |
| `retail_ml.churn_monitor_sample` and `model_monitor_history` | Selected customer scores by cutoff and version, with monitoring summaries by version and cutoff. | The 1,000-row budget applies across retries for each cutoff and version. Previously sampled customers retain their slots when the eligible population changes. The first sampled prediction carries scoring_run_id, model_run_id and scoring_publication_id. These fields are nullable for legacy samples and remain unchanged by rescoring. Outcomes become eligible after 30 subsequent covered days. Unknown outcomes remain null. Delayed labels update prior cohorts without changing their original predictions. |
| `retail_ml.scoring_feature_profiles` | Feature quantiles grouped by scoring generation and model lineage. | A missing tenure distribution can reflect an older model that did not use that feature. Check the recorded cutoff and version before comparing distributions. |

Read the [architecture and notebook guide](../RetailAI_EndToEnd_Lakehouse/README.md),
[publication implementation](../RetailAI_EndToEnd_Lakehouse/retail_publication.py)
and [table growth review](TABLE_GROWTH_REVIEW.md) for recovery and operational use.

## Monetary field inventory

These are source-defined current types, not a claim that live table metadata was read. Initial/daily generators emit Python floats and the active streaming DDL explicitly uses DOUBLE. Derived legacy monetary SQL therefore produces DOUBLE. The optional `retail-usd-decimal-v2` candidates leave those physical schemas unchanged until a separately approved migration.

| Layer / relation | Every monetary field at this grain | Current source-defined type | Isolated v2 type |
| --- | --- | --- | --- |
| Bronze `products` | `price`, `cost` | DOUBLE | DECIMAL(12,2) |
| Bronze `orders` | `order_total`, `discount_amount`, `tax_amount` | DOUBLE | DECIMAL(12,2) |
| Bronze `order_items` | `unit_price`, `line_total` | DOUBLE | DECIMAL(12,2) |
| Bronze `payments` | `amount` | DOUBLE | DECIMAL(12,2) |
| Bronze `returns` | `refund_amount` | DOUBLE | DECIMAL(12,2) |
| Bronze `inventory_events` | `unit_cost` | DOUBLE | DECIMAL(12,2); no inventory-valuation mart is implemented |
| Silver `dim_products` | `price`, `cost`, `gross_margin` | DOUBLE | DECIMAL(12,2) |
| Silver `fact_orders` | `order_total`, `discount_amount`, `tax_amount`, `net_sales_before_refunds`, `approved_refund_amount`, `net_revenue` | DOUBLE | DECIMAL(12,2) |
| Silver `fact_order_items` | `unit_price`, `line_total`, `net_line_total` | DOUBLE | DECIMAL(12,2) |
| Silver `fact_payments`; `fact_returns` | `amount`; `refund_amount` | DOUBLE | DECIMAL(12,2) |
| Gold `daily_sales_summary` | `total_revenue`, `avg_order_value`, `total_discounts` | DOUBLE | DECIMAL(22,2) |
| Gold `customer_kpis` | `total_revenue`, `avg_order_value` | DOUBLE | DECIMAL(22,2) |
| Gold `customer_lifetime_value` | `historical_revenue`, `avg_order_value`, `baseline_3yr_clv` | DOUBLE | DECIMAL(22,2) |
| Gold `customer_360` | `total_revenue`, `avg_order_value`, `baseline_3yr_clv` | DOUBLE | DECIMAL(22,2) |
| Gold `product_kpis` | `price`; `total_revenue`, `approved_refunds` | DOUBLE | Price DECIMAL(12,2); aggregates DECIMAL(22,2) |
| Gold `store_performance`; `executive_kpi` | `total_revenue`, `avg_order_value` in each | DOUBLE | DECIMAL(22,2) |
| AvailableNow `realtime_order_events`; Lakeflow `orders_bronze_stream` | `order_total`, `discount_amount`, `tax_amount` | DOUBLE; raw JSON remains retained | Candidate event amounts DECIMAL(12,2) |
| AvailableNow `fact_orders_realtime`; Lakeflow `orders_silver_stream` | `order_total`, `discount_amount`, `tax_amount`, legacy `net_revenue` | DOUBLE | Candidate amounts and recognized gross/discount/tax/pre-refund amounts DECIMAL(12,2); legacy `net_revenue` name is not reused for unsupported refund semantics |
| AvailableNow `live_sales_minute`; Lakeflow `live_sales_minute_pipeline` | `gross_sales`, `discounts`, `revenue`, `avg_order_value` | DOUBLE | Versioned stream gross/discount/tax/pre-refund revenue/AOV metrics DECIMAL(22,2); see the streaming contract for exact names |

The batch inventory contains **10 source monetary fields, 14 monetary Silver projections and 18 monetary Gold projections**. The count includes distinct projected columns, not distinct business concepts. `discount_pct` is a fraction (DOUBLE to DECIMAL(3,2)); `margin_pct` is a percentage (legacy DOUBLE, candidate DECIMAL(22,2), which accommodates the full accepted price/cost ratio range). Quantity, units, loyalty points, ratings, probabilities, accuracy/error ratios, state sizes and execution timings are not money. Shipment `weight_kg` is not a shipping charge. There is no shipping-cost field, foreign-exchange conversion or additional tax model in this repository.

| Consumer / boundary | Monetary projections and compatibility requirement |
| --- | --- |
| `RESULTS_DASHBOARD.py` | Executive `total_revenue_usd`/`avg_order_value_usd`; daily `revenue`/`aov`; customer lifetime revenue/AOV/CLV; segment `avg_revenue`; anomaly customer revenue; product `price` and `baseline_revenue_estimate`; streaming discounts/revenue/AOV. Explicit DOUBLE casts were removed. `predicted_units` is BIGINT; the revenue estimate still inherits legacy price type until the price reader is migrated. Forecast revenue remains a model estimate, not realized sales. |
| `AGENT_CHAT.py`, `05_genai_agent.py`, `retail_agent_contract.py` | Executive, grouped/date/channel sales, customer revenue, churn-cohort revenue and streaming revenue. Numeric monetary evidence now retains Decimal and null means unavailable. Existing currency display and publication checks remain in place. |
| `dashboards/retail_gold_explorer.lvdash.json` | `customer_360` revenue/AOV/CLV and SUM(total_revenue); streaming gross/discount/revenue/AOV and SUM(revenue). Source bindings remain legacy; native AI/BI result metadata/rendering needs verification before an approved binding change. |
| `extensions/genie/retail_ai_space.json` | Revenue example sums `daily_sales_summary.total_revenue` by channel. It inherits table types; instructions, result metadata and expected answers must be checked on the isolated candidate before live table-binding changes. |
| `extensions/app/app.py` | Dashboard total revenue/AOV, customer average revenue/AOV, channel revenue; chat revenue/AOV, customer revenue/AOV, product net revenue/refunds and store revenue. SQL results remain strings at the HTTP boundary; authoritative currency rendering uses integer cents, not JavaScript Number. Nonmonetary display uses Number. |
| `04_ml_training.py` and forecast helper | Churn, segmentation and anomaly features are order activity/recency/tenure, with no monetary feature. Model probabilities/errors are approximate nonmonetary values. Forecast units are rounded BIGINT; multiplying by a future Decimal price is decimal arithmetic. No money-to-float ML boundary is required by the current model. |
| `sql/check_realtime_parity.sql`, quality/runtime checks and fixtures | Legacy comparison aliases inherit DOUBLE until migration. Versioned retained-history reconciliation uses shared Decimal expressions; the old checkpoints and readers remain intact. Generated float fixtures are deliberate legacy-conversion inputs, not evidence of native stored schemas. |

See [monetary migration](MONETARY_MIGRATION.md) for the precision derivation, source constraints, rounding/invalid policies, version-pinned dry-run, immutable preparation, reader acceptance and rollback.
