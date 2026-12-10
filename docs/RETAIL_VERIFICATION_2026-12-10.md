# Retail verification — 2026-12-10 UTC

This record describes the deployed synthetic-data workload observed on 2026-12-10. It is a point-in-time verification, not a claim about future runs or production model quality.

## End-to-end and release

- The Retail job `811838708955398` completed run `412457505183431` successfully. Setup, bronze ingestion, silver/gold curation, data quality, ML, streaming, runtime validation, and maintenance all succeeded. The ML task's first three attempts failed on SQL `VALUES` syntax before the deployment fix in #31; attempt 3 succeeded after that fix.
- The release for week beginning 2026-12-07 was recorded at 06:13 UTC. Churn model v15 and segmentation model v14 were READY and share MLflow run `ffae20a1115d4c8fb574d0457ed0470d`; the anomaly artifact references the same run.
- A separate inference-only run `389430636268427` succeeded on the same UTC day. Registry versions were unchanged before and after, and the resulting 10,000 unique customer predictions used churn v15 and the recorded training run. This demonstrates same-day reuse of the weekly release; a subsequent-day run has not yet been observed.
- The latest model monitoring row reports held-out F1 0.8751 and PR AUC 0.8765, mean churn probability 0.5128, and orders-mean shift 0.0237 standard deviations. These are synthetic-data, temporal holdout metrics, not evidence of real-world performance. The matured sample size was zero, so matured F1 was unavailable.

## Data and replay

- Same-day replay run `1118716796880860` succeeded through ingestion, curation, AvailableNow streaming, and maintenance inspection. The `daily_20261210` manifest remained CURATED with 90 expected rows. Before and after replay, orders, items, payments and silver orders each had 30 rows and 30 distinct IDs; landed events had 500 rows and 500 distinct IDs. The Gold sales total and corresponding non-cancelled Silver order count both remained 65. These checks cover the selected batch and aggregate, not every possible upstream change.
- The demand forecast contained 1,000 distinct products, no negative predicted units, and 21 backtest days per product. Mean per-product backtest MAE was 0.8475 units. The method is an eight-week weekday-mean baseline with zero-sale days included, not a calibrated forecast.
- Unity Catalog lineage reported Bronze orders and returns upstream of Silver `fact_orders`; Silver customers and orders upstream of ML `churn_predictions`; predictions and delayed-label samples upstream of Gold `model_monitoring`; and Silver order items, orders and products upstream of `demand_forecast`.

## Runtime and dashboard

- Latest runtime validation reported 32 PASS checks: 18 core, 9 object, 3 streaming, 1 ML and 1 Free Edition check. GenAI and Lakeflow each reported SKIP; neither is represented as a passed check.
- The unpublished `retail_gold_explorer` dashboard draft matched the parsed Git definition. EXPLAIN succeeded without analysis errors for all four datasets: customer 360, data-quality KPI, live sales minute and model monitoring. EXPLAIN validates query analysis, not visual presentation or future data availability.
