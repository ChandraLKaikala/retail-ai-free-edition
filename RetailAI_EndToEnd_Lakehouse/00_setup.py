# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 00 · Project Setup — Free Edition E2E v4.0
# MAGIC Creates the governed schemas, metadata-driven quality rules, monitoring tables, and a Unity Catalog managed volume used by the Free Edition streaming demo.
# MAGIC
# MAGIC **Manual notebook order:** `00_setup` → `01_bronze_ingestion` → `02_silver_gold_pipeline` → `03_data_quality_checks` → `04_ml_training` → `05_genai_agent` → `06_realtime_streaming` → `07_runtime_validation`.
# MAGIC
# MAGIC `06_realtime_streaming` is deliberately **serverless-safe**: it lands a finite event batch in a Unity Catalog Volume, consumes all newly available files with Structured Streaming `Trigger.AvailableNow()`, updates Bronze/Silver/Gold, then exits. Re-run it to simulate the next near-real-time increment.
# MAGIC
# MAGIC `06B_lakeflow_pipeline_source` is the managed Lakeflow pipeline source used by the companion Declarative Automation Bundle (DAB). Do not run that notebook directly; Lakeflow evaluates it in pipeline context.

# COMMAND ----------

# DBTITLE 1,Setup & UTC Timezone
import re
try:
    _default_catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
except Exception:
    _default_catalog = "workspace"
dbutils.widgets.text("catalog", _default_catalog, "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or _default_catalog
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")
PROJECT_VERSION = "4.0-free-edition-e2e-2026-09-21"

spark.conf.set("spark.sql.session.timeZone", "UTC")
if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Required UTC session configuration was not applied")
for key, value in {
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.autoCompact.enabled": "true",
}.items():
    try:
        spark.conf.set(key, value)
    except Exception as error:
        print(f"Optional Spark configuration {key} unavailable ({type(error).__name__})")

schemas = ["retail_bronze", "retail_silver", "retail_gold", "retail_ml",
           "retail_genai", "retail_quality", "retail_monitoring", "retail_metrics", "retail_realtime"]
for s in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{s}")
    print(f"✓ Schema ready: {CAT}.{s}")



print(f"\n✅ Catalog: {CAT} | schemas ready: {len(schemas)} | version: {PROJECT_VERSION}")

# COMMAND ----------

# DBTITLE 1,Quality Rules Table
from pyspark.sql import Row
spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.retail_quality.quality_rules (rule_id STRING,dataset STRING,field STRING,rule_type STRING,description STRING,severity STRING,threshold DOUBLE,enabled BOOLEAN,check_expression STRING) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_quality.quality_rules IS 'Metadata-driven data quality rules: each row defines a SQL check_expression evaluated against Bronze tables'")
# 2026-12-09: referential-integrity rules use NOT EXISTS (null-safe) instead of
# a NOT IN subquery — NOT IN returns UNKNOWN (no rows flagged) when the
# subquery contains a NULL, so orphan rows would silently pass.
# NOT IN against literal value lists (QR019/QR020/QR022/QR023) is safe and unchanged.
from retail_quality_policy import previous_rules, reviewed_rules

rules = reviewed_rules(CAT)
previous = previous_rules(CAT)
fields = ("rule_id", "dataset", "field", "rule_type", "description", "severity", "threshold", "enabled", "check_expression")
schema = "rule_id STRING, dataset STRING, field STRING, rule_type STRING, description STRING, severity STRING, threshold DOUBLE, enabled BOOLEAN, check_expression STRING, previous_sql STRING"
seed = [row + (previous.get(row[0]),) for row in rules]
spark.createDataFrame(seed, schema).createOrReplaceTempView("_retail_reviewed_quality_rules")
columns = ", ".join(fields)
source_columns = ", ".join(f"s.{field}" for field in fields)
spark.sql(f"""
MERGE INTO {CAT}.retail_quality.quality_rules t USING _retail_reviewed_quality_rules s
ON t.rule_id = s.rule_id
WHEN MATCHED AND t.check_expression = s.previous_sql
  AND t.dataset = s.dataset AND t.field <=> s.field
THEN UPDATE SET t.check_expression = s.check_expression
WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({source_columns})
""")
print(f"Reviewed quality rules available: {len(rules)}")

# COMMAND ----------

# DBTITLE 1,Monitoring Tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.curation_publication (
  dataset_group STRING NOT NULL, publication_id STRING NOT NULL,
  candidate_version STRING NOT NULL, published_version STRING,
  status STRING NOT NULL, started_at TIMESTAMP NOT NULL, published_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.pipeline_runs (
  run_id STRING, notebook STRING, layer STRING, status STRING, rows_written LONG,
  start_time TIMESTAMP, end_time TIMESTAMP, duration_seconds DOUBLE, 
  project_version STRING, environment STRING, error_message STRING
) USING DELTA
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 14 days'
)
""")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_monitoring.pipeline_runs IS 'Pipeline execution audit log: one row per notebook run with status, row count, and timing'")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.streaming_metrics (
  stream_name STRING, microbatch_id LONG, input_rows LONG, bronze_rows LONG,
  silver_rows LONG, batch_started_at TIMESTAMP, batch_finished_at TIMESTAMP,
  processing_ms LONG, event_lag_seconds DOUBLE, status STRING, error_message STRING
) USING DELTA
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 14 days'
)
""")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_monitoring.streaming_metrics IS 'Streaming microbatch health metrics: processing time, event lag, and row counts per batch'")
_stream_cols = {f.name for f in spark.table(f"{CAT}.retail_monitoring.streaming_metrics").schema.fields}
if "event_lag_seconds" not in _stream_cols:
    spark.sql(f"ALTER TABLE {CAT}.retail_monitoring.streaming_metrics ADD COLUMNS (event_lag_seconds DOUBLE)")

FILE_VOLUME = "retail_ai_files"
try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.retail_monitoring.{FILE_VOLUME} COMMENT 'Retail AI Free Edition landing files and streaming checkpoints'")
    print(f"✓ Unity Catalog volume ready: {CAT}.retail_monitoring.{FILE_VOLUME}")
except Exception as e:
    print("⚠ Could not create the managed volume automatically.")
    print(f"  Grant CREATE VOLUME on {CAT}.retail_monitoring or create {CAT}.retail_monitoring.{FILE_VOLUME} manually.")
    print(f"  Details: {str(e)[:220]}")

print("\n" + "="*60)
print("✅ SETUP COMPLETE — FREE EDITION READY")
print("="*60)
print(f"Catalog: {CAT} | Schemas: {len(schemas)} | Quality rules: {len(rules)}")
print("Storage: Unity Catalog managed volume (no DBFS root dependency)")
print("Streaming mode: Trigger.AvailableNow() for serverless notebooks/jobs")
print("="*60)
