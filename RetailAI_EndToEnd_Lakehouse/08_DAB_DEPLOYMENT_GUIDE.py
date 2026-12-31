# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 08 · Declarative Automation Bundle (DAB) Deployment Guide
# MAGIC The DBC and DAB serve different purposes: **DBC = notebook import**, **DAB = resource deployment**. Use the committed bundle at the repo root (`databricks.yml` plus `resources/job.yml` and `resources/pipeline.yml`) when you want Databricks to create/update Jobs and the Lakeflow pipeline automatically. There is no longer a separate DAB zip to unzip — the earlier companion ZIP `retail-ai-free-edition-dab-v4.0.zip` is retired and is not the source of truth; the repo-root bundle files are.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Review the existing deployment first
# MAGIC The bundle requires Databricks CLI 1.32.0 or newer; use exactly 1.32.0 for guarded plan and deployment, and use the deployment owner identity. Read `docs/DATABRICKS_CI_CD.md` before changing resources. The adopted `free` deployment expects job `811838708955398` and pipeline `1db25312-b953-48a5-8a4f-93911b371c9d`. These are repository expectations; confirm them with current read-only workspace evidence.
# MAGIC From the repository root, validate and inspect the existing bindings before planning a change:
# MAGIC 
# MAGIC ```bash
# MAGIC databricks bundle validate -t free
# MAGIC databricks bundle summary -t free
# MAGIC databricks bundle plan -t free -o json > retail-bundle-plan.json
# MAGIC ```
# MAGIC 
# MAGIC Confirm protected resource IDs, eight task dependencies, the daily 22:00 America/Chicago schedule, existing notebook paths, and the target catalog. Do not deploy a plan that creates a replacement for an existing resource. Apply an approved saved plan with `databricks bundle deploy -t free --plan retail-bundle-plan.json`; an on-demand job run is a separate workspace action requiring authorization.
# MAGIC 
# MAGIC The E2E Job runs sequentially, including AvailableNow before runtime validation. Its final task considers compaction on Sundays. VACUUM remains disabled unless the operator explicitly verifies reader and recovery retention for that invocation. GenAI and the separate Lakeflow pipeline run on demand; check shared Free Edition pipeline capacity before authorizing an update.

# COMMAND ----------

# DBTITLE 1,DAB Deployment Guide - Recommendations
# MAGIC %md
# MAGIC ## Existing pipeline
# MAGIC Bind an unbound existing resource **before the first deployment**, only after confirming that another bundle does not own it: `databricks bundle deployment bind <key> <existing-id> -t free`. Recheck summary and plan afterward. The scheduled AvailableNow path and the manual Lakeflow path read the same landing folder and write separate tables. Preserve their existing checkpoints.
# MAGIC 
# MAGIC ## Recommended submission/demo
# MAGIC Use the DAB-managed E2E job for repeatability. Show `RESULTS_DASHBOARD`, `AGENT_CHAT`, MLflow runs, data-quality results, the Lakeflow pipeline graph, and `07_runtime_validation` as evidence that the pieces connect end to end.
# MAGIC 
# MAGIC ## Implemented controls and verification limits
# MAGIC The source implements these controls; passing source checks alone does not establish native runtime acceptance or production readiness:
# MAGIC - **UTC timezone** (`spark.sql.session.timeZone = UTC`) for consistent timestamps
# MAGIC - **Enhanced monitoring** with `duration_seconds`, `project_version`, `environment` in `pipeline_runs`
# MAGIC - **DQ blocking logic**: critical/error failures halt the pipeline
# MAGIC - **DQ diagnostics** retain bounded match counts and rule/run identity; older stored samples need separate privacy review
# MAGIC - **Semantic naming**: `fact_inventory_daily_movement`, `baseline_3yr_clv`, `recency_risk`
# MAGIC - **Governance comments** on selected managed tables
# MAGIC - **Free Edition constraints**: no GPU/deep learning; serverless `Trigger.AvailableNow()` only
