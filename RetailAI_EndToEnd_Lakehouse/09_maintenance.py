# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 09 · Maintenance: OPTIMIZE and VACUUM owned Delta tables
# MAGIC **Cell 1:** OPTIMIZE then VACUUM (RETAIN 168 HOURS = 7 days) every Bronze, Silver, Gold
# MAGIC and ML table listed in `sql/maintenance.sql`. This is the 9th and final task of the
# MAGIC DAB job `retail_ai_e2e_job` (task key `maintenance`, after `runtime_validation`):
# MAGIC housekeeping only — it compacts owned Delta files and removes files older than the
# MAGIC retention window. It does not change any row, schema, or quality result, and it never
# MAGIC touches any other project's tables.

# COMMAND ----------

# DBTITLE 1,Maintenance Setup
import re
try:
    _default_catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
except Exception:
    _default_catalog = "workspace"
dbutils.widgets.text("catalog", _default_catalog, "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or _default_catalog
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")
# Pin UTC so maintenance timestamps are reproducible across environments.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Cell 1 (continued): the full owned-table list, in Bronze -> Silver -> Gold -> ML
# order. Must stay identical to the OPTIMIZE list in sql/maintenance.sql —
# tests/test_contract.py asserts the two lists match exactly.
TABLES = [
    f"{CAT}.retail_bronze.customers",
    f"{CAT}.retail_bronze.orders",
    f"{CAT}.retail_bronze.order_items",
    f"{CAT}.retail_bronze.products",
    f"{CAT}.retail_silver.fact_orders",
    f"{CAT}.retail_silver.dim_customers",
    f"{CAT}.retail_gold.customer_360",
    f"{CAT}.retail_gold.product_kpis",
    f"{CAT}.retail_gold.data_quality_kpi",
    f"{CAT}.retail_gold.live_sales_minute",
    f"{CAT}.retail_ml.churn_predictions",
]

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** For each table that exists, run OPTIMIZE, then VACUUM RETAIN 168 HOURS
# MAGIC (7 days), optionally reporting exact row counts. A missing table is skipped and reported, not
# MAGIC silently treated as maintained. No .cache()/.persist() calls: Databricks
# MAGIC serverless rejects them.

# COMMAND ----------

dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")
report_row_counts = dbutils.widgets.get("report_row_counts") == "true"

maintained = []
skipped = []
for table_fqn in TABLES:
    if not spark.catalog.tableExists(table_fqn):
        skipped.append(table_fqn)
        print(f"SKIPPED (missing): {table_fqn}")
        continue
    spark.sql(f"OPTIMIZE {table_fqn}")
    spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS")
    maintained.append(table_fqn)
    if report_row_counts:
        row_count = spark.table(table_fqn).count()
        print(f"MAINTAINED: {table_fqn} rows={row_count:,}")
    else:
        print(f"MAINTAINED: {table_fqn}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Summary only. If any expected table was missing, fail loudly so
# MAGIC the Job run is not mistaken for a complete maintenance pass.

# COMMAND ----------

print(f"Maintenance complete: {len(maintained)}/{len(TABLES)} tables optimized and vacuumed.")
if skipped:
    raise RuntimeError(f"Maintenance incomplete: missing tables: {skipped}")
print("Maintenance complete. No rows, schemas or quality results changed.")
