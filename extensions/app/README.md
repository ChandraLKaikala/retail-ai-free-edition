# Retail Databricks App

This source is for the existing `retail-ai-platform` app. The app uses its service principal and runs predefined read-only queries on the Retail tables. Set `DATABRICKS_WAREHOUSE_ID` when the principal can see multiple SQL warehouses. With one visible warehouse, the app selects it automatically. `RETAIL_CATALOG` defaults to `workspace`.

The enabled GitHub Actions deployment syncs target `free` and deploys this source to the existing app. For a manual deployment, sync target `free`, then deploy a snapshot of the `extensions/app` directory under that target's deployed files path to the existing app. Verify that `/api/metrics` returns populated data after deployment. On Free Edition, app compute automatically stops after its allotted runtime and can be restarted when needed.
