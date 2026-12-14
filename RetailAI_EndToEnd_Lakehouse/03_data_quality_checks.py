# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC ## 03 - Data Quality Checks
# MAGIC ### Metadata-Driven Quality Framework
# MAGIC 
# MAGIC **How it works:** This notebook reads all enabled rules from `retail_quality.quality_rules` and dynamically executes each rule's `check_expression` SQL against the Bronze layer. Operators can configure enabled flags, severity and thresholds. Query definitions are reviewed in the repository.
# MAGIC 
# MAGIC **Quality Rules:** **40 seeded rules** across all Bronze tables
# MAGIC 
# MAGIC **Rule Types:**
# MAGIC * Uniqueness (primary keys)
# MAGIC * Completeness (NOT NULL checks)
# MAGIC * Validity (format, range, domain)
# MAGIC * Referential Integrity (foreign keys)
# MAGIC * Timeliness (future date checks)
# MAGIC * Consistency (cross-field validation)
# MAGIC 
# MAGIC **Severity Levels:** Stored values must be exactly `critical`, `error`, `warning`, or `informational`. Unknown or missing severity blocks publication.
# MAGIC 
# MAGIC **Output:** Pass/Fail status, violation counts, failure percentages — written to `quality_results` and aggregated into `quality_summary`

# COMMAND ----------

# DBTITLE 1,DQ Engine with Blocking Failures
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
import uuid
from datetime import datetime, timezone
from pyspark.sql import Row
from retail_publication import publish_quality_candidate, quality_candidate
from retail_quality_policy import (
    authorized_query, diagnostic_queries, evaluate_quality,
    quality_rule_revision, redacted_diagnostic_summary, reviewed_rules,
)

spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_ID = str(uuid.uuid4())[:8]
NOW = datetime.now(timezone.utc).replace(tzinfo=None)
publication = f"{CAT}.retail_monitoring.curation_publication"
manifest = f"{CAT}.retail_monitoring.ingestion_manifest"
pending = quality_candidate(spark, publication)


RESULT_SCHEMA = """
  result_id STRING, rule_id STRING, dataset STRING, field STRING, severity STRING,
  rule_type STRING, description STRING, total_records LONG, passed_records LONG,
  failed_records LONG, failure_pct DOUBLE, threshold DOUBLE, status STRING,
  run_id STRING, evaluated_at TIMESTAMP, rule_revision STRING
"""
spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.retail_quality.quality_results ({RESULT_SCHEMA}) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.retail_quality.quality_results_history ({RESULT_SCHEMA}) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.logRetentionDuration' = 'interval 30 days')")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_quality.quality_results IS 'Latest data quality evaluation results: one row per rule per run with pass/fail status and violation counts'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_quality.quality_results_history IS 'Historical data quality results retained for trend analysis across multiple runs'")

reviewed = {rule[0]: rule for rule in reviewed_rules(CAT)}
rules = spark.sql(f"""
  SELECT rule_id, dataset, field, rule_type, description, severity, threshold, check_expression
  FROM {CAT}.retail_quality.quality_rules
  WHERE enabled = true ORDER BY rule_id
""").limit(len(reviewed) + 1).collect()
if len(rules) > len(reviewed):
    raise RuntimeError("Enabled quality manifest exceeds the approved rule count.")

diagnostics = diagnostic_queries(CAT)
if not rules or len({rule.rule_id for rule in rules}) != len(rules):
    raise RuntimeError("Quality manifest requires enabled, uniquely identified rules.")

dataset_counts = {}
for rule in rules:
    if rule.dataset not in dataset_counts and rule.dataset in {item[1] for item in reviewed.values()}:
        dataset_counts[rule.dataset] = spark.table(f"{CAT}.retail_bronze.{rule.dataset}").count()
empty_datasets = sorted(name for name, total in dataset_counts.items() if total == 0)
results, errors, failure_samples = [], [], []
critical_failures, error_failures = [], []

for r in rules:
    threshold = None
    try:
        threshold = float(r.threshold)
        check = authorized_query(r, reviewed)
        total = dataset_counts[r.dataset]
        failed = spark.sql(check).first()[0] if total else 0
        pct, status = evaluate_quality(total, failed, r.threshold)
    except Exception as e:
        errors.append(f"{r.rule_id}: {type(e).__name__}")
        total, failed, pct, status = dataset_counts.get(r.dataset), None, None, "ERROR"

    if status == "FAIL" and failed > 0 and r.rule_id in diagnostics:
        try:
            summary = redacted_diagnostic_summary(spark.sql(diagnostics[r.rule_id]))
            if summary is not None:
                failure_samples.append(Row(
                    sample_id=f"{r.rule_id}_{RUN_ID}_{len(failure_samples)}",
                    rule_id=r.rule_id, dataset=r.dataset, field=r.field,
                    failing_value=summary, run_id=RUN_ID, captured_at=NOW
                ))
        except Exception as exc:
            print(f"Diagnostic sample unavailable for {r.rule_id}: {type(exc).__name__}")

    results.append(Row(
        result_id=f"{r.rule_id}_{RUN_ID}", rule_id=r.rule_id, dataset=r.dataset,
        field=r.field, severity=r.severity, rule_type=r.rule_type, description=r.description,
        total_records=total, passed_records=total-failed if failed is not None else None, failed_records=failed,
        failure_pct=pct, threshold=threshold, status=status,
        run_id=RUN_ID, evaluated_at=NOW, rule_revision=quality_rule_revision(r)
    ))
    
    # Track blocking failures
    if status in ("FAIL", "ERROR"):
        outcome = "rule could not be evaluated" if status == "ERROR" else f"{failed} violations, {pct}%"
        detail = f"{r.rule_id}: {r.description} ({outcome})"
        if r.severity == "critical":
            critical_failures.append(detail)
        elif r.severity == "error":
            error_failures.append(detail)

# Write results
result_df = spark.createDataFrame(results, schema=RESULT_SCHEMA)
result_df.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{CAT}.retail_quality.quality_results")
result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"{CAT}.retail_quality.quality_results_history")

# Write failure samples
if failure_samples:
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CAT}.retail_quality.quality_failure_samples (
      sample_id STRING, rule_id STRING, dataset STRING, field STRING,
      failing_value STRING, run_id STRING, captured_at TIMESTAMP
    ) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
    """)
    spark.sql(f"COMMENT ON TABLE {CAT}.retail_quality.quality_failure_samples IS 'Bounded diagnostic counts by rule, dataset and field. Historical rows can contain sample values.'")
    sample_df = spark.createDataFrame(failure_samples)
    sample_df.write.format("delta").mode("append").saveAsTable(f"{CAT}.retail_quality.quality_failure_samples")
    print(f"✓ Captured {len(failure_samples)} rule diagnostic summaries")

passed = sum(r.status == "PASS" for r in results)
failed = sum(r.status == "FAIL" for r in results)
errored = sum(r.status == "ERROR" for r in results)
print(f"DQ Engine: {len(rules)} rules | {passed} PASS | {failed} FAIL | {errored} ERROR")
for e in errors:
    print(f"⚠ {e}")

# Persist latest attempt diagnostics before any blocking exception. Publication remains gated.
gate_status = 'FAILED' if empty_datasets or critical_failures or error_failures or errored else 'PENDING'
engine_status = 'FAILED'
error_message = ''
kpi_written = False
try:
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CAT}.retail_quality.quality_summary AS
    SELECT severity, COUNT(*) AS rule_count,
           SUM(CASE WHEN status='PASS' THEN 1 ELSE 0 END) AS passed,
           SUM(CASE WHEN status='FAIL' THEN 1 ELSE 0 END) AS failed,
           SUM(CASE WHEN status='ERROR' THEN 1 ELSE 0 END) AS errors,
           ROUND(SUM(CASE WHEN status='PASS' THEN 1 ELSE 0 END)*100.0/COUNT(*),1) AS pass_rate_pct
    FROM {CAT}.retail_quality.quality_results GROUP BY severity
    """)
    spark.sql(f"COMMENT ON TABLE {CAT}.retail_quality.quality_summary IS 'Aggregated DQ pass/fail counts and pass rate by severity level'")
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CAT}.retail_gold.data_quality_kpi AS
    SELECT current_date() AS report_date, COUNT(*) AS total_rules,
           COUNT_IF(status='PASS') AS total_passed, COUNT_IF(status='FAIL') AS total_failed,
           COUNT_IF(status='ERROR') AS total_errors,
           ROUND(COUNT_IF(status='PASS')*100.0/NULLIF(COUNT(*),0),1) AS overall_pass_rate_pct,
           MAX(run_id) AS evaluation_run_id, MAX(evaluated_at) AS evaluated_at,
           '{gate_status}' AS quality_gate_status
    FROM {CAT}.retail_quality.quality_results
    """)
    kpi_written = True
    spark.sql(f"COMMENT ON TABLE {CAT}.retail_gold.data_quality_kpi IS 'Single-row DQ KPI: total rules, passed, failed, errors, and overall pass rate'")
    # BLOCKING FAILURES: Critical and Error severity failures stop the pipeline
    if empty_datasets:
        raise RuntimeError(f"Quality gate found empty datasets: {empty_datasets}")
    if critical_failures:
        print("\n" + "="*60)
        print("❌ CRITICAL DQ FAILURES - PIPELINE BLOCKED")
        print("="*60)
        for f in critical_failures:
            print(f"  • {f}")
        raise ValueError(f"Pipeline halted: {len(critical_failures)} critical data quality failure(s) detected. Fix data issues before proceeding.")

    if error_failures:
        print("\n" + "="*60)
        print("❌ ERROR DQ FAILURES - PIPELINE BLOCKED")
        print("="*60)
        for f in error_failures:
            print(f"  • {f}")
        raise ValueError(f"Pipeline halted: {len(error_failures)} error-level data quality failure(s) detected. Fix data issues before proceeding.")
    # Publish temporal coverage only after transformation and quality both succeed.
    if errored:
        raise RuntimeError(f"Quality evaluation had {errored} rule execution error(s); coverage was not published.")
    if pending is not None:
        publish_quality_candidate(spark, publication, manifest, pending)
    spark.sql(f"""
    UPDATE {CAT}.retail_gold.data_quality_kpi
    SET quality_gate_status = 'PASSED'
    WHERE evaluation_run_id = :run_id
    """, args={"run_id": RUN_ID})
    engine_status = 'SUCCEEDED'
except Exception as exc:
    error_message = f'Quality gate failed ({type(exc).__name__}). See run diagnostics.'
    if kpi_written and gate_status == 'PENDING':
        try:
            spark.sql(f"""
            UPDATE {CAT}.retail_gold.data_quality_kpi
            SET quality_gate_status = 'FAILED'
            WHERE evaluation_run_id = :run_id
            """, args={"run_id": RUN_ID})
        except Exception as status_error:
            print(f"Could not record quality gate status ({type(status_error).__name__}).")
    raise
finally:
    _dq_end = datetime.now(timezone.utc).replace(tzinfo=None)
    _dq_duration = round((_dq_end - NOW).total_seconds(), 2)
    run_df = spark.createDataFrame([(RUN_ID,'03_data_quality_checks','quality',engine_status,int(len(results)),NOW,_dq_end,_dq_duration,PROJECT_VERSION,'free-edition',error_message)],
        ['run_id','notebook','layer','status','rows_written','start_time','end_time','duration_seconds','project_version','environment','error_message'])
    try:
        run_df.write.format('delta').mode('append').saveAsTable(f"{CAT}.retail_monitoring.pipeline_runs")
    except Exception as audit_error:
        if engine_status == 'SUCCEEDED':
            raise
        print(f"Could not record failed quality run ({type(audit_error).__name__}).")
    print(f"Quality complete | rules={len(results)} | pass={passed} | fail={failed} | errors={errored} | engine={engine_status} | duration={_dq_duration}s")
