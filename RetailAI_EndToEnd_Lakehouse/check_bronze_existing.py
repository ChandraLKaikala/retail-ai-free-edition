# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Check Bronze Existing Data
# MAGIC Condition task to determine if Bronze ingestion should run for the scheduled business date.
# MAGIC Checks the ingestion_manifest for a CURATED batch matching the job's business date.
# MAGIC Sets task value `has_data` to "true" if data exists (skip ingestion), "false" otherwise (run ingestion).

# COMMAND ----------

import re

# Get parameters
dbutils.widgets.text("catalog", "workspace", "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or "workspace"
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")

# Get the business date from job parameter (same as bronze_ingestion uses)
dbutils.widgets.text("business_date", "", "UTC date (YYYY-MM-DD)")
business_date_str = dbutils.widgets.get("business_date").strip()

if not business_date_str:
    # Fallback: use current date if not provided
    from datetime import datetime, timezone
    business_date_str = datetime.now(timezone.utc).date().isoformat()

from datetime import date
try:
    business_date = date.fromisoformat(business_date_str)
except ValueError:
    raise ValueError(f"Invalid business_date format: {business_date_str}. Expected YYYY-MM-DD.")

MANIFEST = f"{CAT}.retail_monitoring.ingestion_manifest"

# Check if a CURATED batch exists for this business date
# The batch_id pattern is daily_YYYYMMDD
batch_id = f"daily_{business_date:%Y%m%d}"

result = spark.sql(f"""
    SELECT status FROM {MANIFEST}
    WHERE batch_id = :batch_id AND status = 'CURATED'
    LIMIT 1
""", args={"batch_id": batch_id}).first()

if result:
    has_data = "true"
    print(f"Data already exists for {business_date_str} (batch_id: {batch_id}, status: CURATED). Skipping bronze ingestion.")
else:
    has_data = "false"
    print(f"No curated data found for {business_date_str} (batch_id: {batch_id}). Bronze ingestion will run.")

# Set task value for condition task
dbutils.jobs.taskValues.set(key="has_data", value=has_data)