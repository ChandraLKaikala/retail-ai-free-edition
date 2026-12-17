# Retail AI demo walkthrough

1. Open **Jobs & Pipelines → retail_ai_e2e_job**. Follow Bronze ingestion, Silver/Gold, quality, ML, AvailableNow streaming, runtime validation and maintenance. Inspect the latest successful run before describing its output. The managed Lakeflow pipeline is a separate optional demonstration.
2. Open the [Retail Gold dashboard definition](../dashboards/retail_gold_explorer.lvdash.json). Show current sales and customer metrics, then [forecast and cohort monitoring](FORECAST_AND_COHORT_PANELS.md). Blank delayed outcomes indicate the scoring cohort has not matured.
3. Open the [Retail App](../extensions/app/README.md) and show read-only metrics and keyboard chat if the existing App is running. Otherwise use the source and recorded test evidence. The optional agent notebook has its own reviewed citations and evaluation outputs. Try “revenue by channel” and “daily sales trends” for observed dates in the last 30 UTC days. “Predicted churn rate” is the share of scored customers flagged at the reviewed 50% probability threshold. The results dashboard’s high display band starts at 70%. Observed customer churn requires separate matured labels. Try “Show customer segmentation” for scored purchase frequencies and “List customers with revenue above $1000.00” for up to ten synthetic customer IDs ranked by net revenue. Optional evaluation receipts identify the completed curation publication and pinned scoring Delta version. Run a fresh evaluation after either changes.
4. Explain the release paths. [Bundle deployment](DATABRICKS_CI_CD.md) updates the existing job and pipeline without running either. The App is an explicit opt-in. Use the existing dashboard definition for a separate import/publish flow with the approved warehouse and viewer grants. A suggested Genie definition needs independent space setup and validation.

The project uses synthetic transactions and model outcomes. Deployment, execution, App activation, dashboard publishing, and matured model outcomes have separate evidence.

### Curated dashboard availability

The customer and quality datasets in Retail Gold Explorer require one unique,
complete `PUBLISHED` curation marker. They show no curated rows during an
uncommitted refresh or when the marker is ambiguous. The streaming and model
datasets have independent refresh paths. This applies within each dashboard
query. Separate dashboard queries can run on opposite sides of a release.
