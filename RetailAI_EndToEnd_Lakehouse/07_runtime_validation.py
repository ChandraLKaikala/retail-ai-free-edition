# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 07 · End-to-End Runtime Validation — Free Edition E2E v4.0
# MAGIC Scheduled AvailableNow validation requires nonempty Bronze, Silver and Gold outputs. The latest invocation must agree with its unique workflow receipt, summary and checkpoint-specific microbatch totals.
# MAGIC Run after the core tasks to verify objects, reconciliation, data quality, ML, AvailableNow, and the Unity Catalog volume. With optional validation enabled, require the complete GenAI snapshot within its successful attempt window and all three managed Lakeflow outputs.

# COMMAND ----------

# DBTITLE 1,Validation Setup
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
from datetime import datetime, timezone
from pyspark.sql import Row
from retail_stream_policy import stream_workflow_id, verified_stream_attempt
from retail_stream_recovery import COMMITTED_ROWS_SQL
from retail_agent_contract import (
    EVALUATION_CASES, evaluation_data_identity, evaluation_identity, evaluation_quality_identity,
    fresh, verified_evaluation_rows,
    evaluation_quality_identity as core_quality_identity,
)
from retail_quality_policy import required_business_date_queries
from retail_demand_forecast import invalid_forecast_evidence, verified_forecast_input_versions
import uuid
spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_ID=str(uuid.uuid4())[:8]; NOW_UTC=datetime.now(timezone.utc); NOW=NOW_UTC.replace(tzinfo=None); checks=[]
def add(name,category,status,value,expected,detail=""):
    checks.append(Row(check_name=name,category=category,status=status,actual_value=str(value),expected_value=str(expected),detail=str(detail)[:1000],run_id=RUN_ID,evaluated_at=NOW_UTC))
def scalar(sql): return spark.sql(sql).first()[0]

# COMMAND ----------

dbutils.widgets.dropdown("validate_optional_paths", "false", ["false", "true"], "Validate manual GenAI and Lakeflow")
optional_mode = dbutils.widgets.get("validate_optional_paths")
if optional_mode not in {"false", "true"}:
    raise ValueError("validate_optional_paths must be true or false")
validate_optional = optional_mode == "true"

expected = [
'retail_bronze.customers','retail_bronze.orders','retail_bronze.order_items','retail_silver.fact_orders',
'retail_gold.customer_360','retail_gold.product_kpis','retail_quality.quality_results',
'retail_ml.churn_predictions','retail_monitoring.ingestion_manifest']
for obj in expected:
    ok=spark.catalog.tableExists(f"{CAT}.{obj}"); add(f"object:{obj}","objects","PASS" if ok else "FAIL",ok,True)
reviewed_date_queries = required_business_date_queries(CAT)
queries=[
("uncurated_ingestion_batches",f"SELECT COUNT(*) FROM {CAT}.retail_monitoring.ingestion_manifest WHERE status IS NULL OR status <> 'CURATED'",0),
("orders_customer_fk",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o LEFT ANTI JOIN {CAT}.retail_bronze.customers c ON o.customer_id=c.customer_id",0),
("items_order_fk",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.order_items i LEFT ANTI JOIN {CAT}.retail_bronze.orders o ON i.order_id=o.order_id",0),
("returns_product_order_fk",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.returns r LEFT ANTI JOIN {CAT}.retail_bronze.order_items i ON r.order_id=i.order_id AND r.product_id=i.product_id",0),
("cancelled_shipments",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments s JOIN {CAT}.retail_bronze.orders o ON s.order_id=o.order_id WHERE o.status='Cancelled'",0),
("future_orders",reviewed_date_queries["QR007"],0),
("order_gross_reconciliation",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o LEFT JOIN (SELECT order_id,ROUND(SUM(line_total),2) x FROM {CAT}.retail_bronze.order_items GROUP BY order_id HAVING COUNT(*) = COUNT(line_total)) i ON o.order_id=i.order_id WHERE o.order_total IS NULL OR i.x IS NULL OR ROUND(ABS(o.order_total-i.x),2)>0.01",0),
("returned_orders_have_approved_return",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status='Returned' AND NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.returns r WHERE r.order_id=o.order_id AND r.status='Approved')",0),
("noncancelled_orders_have_completed_payment",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status<>'Cancelled' AND NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.payments p WHERE p.order_id=o.order_id AND p.status='Completed')",0),
("cancelled_orders_have_no_completed_payment",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status='Cancelled' AND EXISTS (SELECT 1 FROM {CAT}.retail_bronze.payments p WHERE p.order_id=o.order_id AND p.status='Completed')",0),
("negative_inventory_stock",f"SELECT COUNT(*) FROM (SELECT product_id,warehouse_id,SUM(quantity) stock FROM {CAT}.retail_bronze.inventory_events GROUP BY product_id,warehouse_id) x WHERE stock<0",0),
("shipment_delivery_temporal",reviewed_date_queries["QR035"],0),
("return_date_temporal",reviewed_date_queries["QR036"],0),
("bronze_silver_order_reconciliation",f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders b LEFT ANTI JOIN {CAT}.retail_silver.fact_orders s ON b.order_id=s.order_id",0),
("silver_gold_customer_reconciliation",f"SELECT COUNT(*) FROM {CAT}.retail_silver.dim_customers s LEFT ANTI JOIN {CAT}.retail_gold.customer_360 g ON s.customer_id=g.customer_id",0),
("silver_bronze_order_reconciliation",f"SELECT COUNT(*) FROM {CAT}.retail_silver.fact_orders s LEFT ANTI JOIN {CAT}.retail_bronze.orders b ON s.order_id=b.order_id",0),
("gold_silver_customer_reconciliation",f"SELECT COUNT(*) FROM {CAT}.retail_gold.customer_360 g LEFT ANTI JOIN {CAT}.retail_silver.dim_customers s ON g.customer_id=s.customer_id",0),
("duplicate_silver_order_keys",f"SELECT COUNT(*)-COUNT(DISTINCT order_id) FROM {CAT}.retail_silver.fact_orders",0),
("duplicate_gold_customer_keys",f"SELECT COUNT(*)-COUNT(DISTINCT customer_id) FROM {CAT}.retail_gold.customer_360",0),
("duplicate_ml_customer_keys",f"SELECT COUNT(*)-COUNT(DISTINCT customer_id) FROM {CAT}.retail_ml.churn_predictions",0),
("ml_missing_customers",f"SELECT COUNT(*) FROM {CAT}.retail_silver.dim_customers s LEFT ANTI JOIN {CAT}.retail_ml.churn_predictions m ON s.customer_id=m.customer_id",0),
("ml_unexpected_customers",f"SELECT COUNT(*) FROM {CAT}.retail_ml.churn_predictions m LEFT ANTI JOIN {CAT}.retail_silver.dim_customers s ON m.customer_id=s.customer_id",0),
("null_churn_predictions",f"SELECT COUNT(*) FROM {CAT}.retail_ml.churn_predictions WHERE churn_probability IS NULL OR isnan(churn_probability) OR churn_probability NOT BETWEEN 0 AND 1",0),
("forecast_negative_units",f"SELECT COUNT(*) FROM {CAT}.retail_ml.demand_forecast WHERE predicted_units IS NULL OR predicted_units < 0",0),
("forecast_empty",f"SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE 0 END FROM {CAT}.retail_ml.demand_forecast",0),
("forecast_duplicate_products",f"SELECT COUNT(*)-COUNT(DISTINCT product_id) FROM {CAT}.retail_ml.demand_forecast",0),
("forecast_invalid_evaluation",f"""SELECT COUNT(*) FROM {CAT}.retail_ml.demand_forecast WHERE forecast_period IS NULL OR forecast_period <> 'next_30d' OR backtest_days IS NULL OR backtest_days <> 21 OR holdout_days IS NULL OR holdout_days <> 7 OR NOT (forecast_days <=> 30)
 OR forecast_origin IS NULL OR forecast_origin > current_date() OR NOT (forecast_start <=> date_add(forecast_origin,1))
 OR NOT (forecast_end <=> date_add(forecast_origin,30)) OR NOT (source_start <=> date_sub(forecast_origin,83))
 OR {invalid_forecast_evidence()}""",0)]
for name,sql,exp in queries:
    try:
        v=scalar(sql); add(name,"core","PASS" if v==exp else "FAIL",v,exp)
    except Exception as e: add(name,"core","FAIL","ERROR",exp,type(e).__name__)

try:
    _, quality_gate = core_quality_identity(spark, CAT)
    add("quality_gate_curation_readback", "core", "PASS" if quality_gate == "PASSED" else "FAIL",
        quality_gate, "PASSED")
except Exception as error:
    add("quality_gate_curation_readback", "core", "FAIL", "ERROR", "PASSED", type(error).__name__)

try:
    forecast_version, products_version = verified_forecast_input_versions(spark, CAT)
    forecast_rows = f"{CAT}.retail_ml.demand_forecast VERSION AS OF {forecast_version} f"
    forecast_products = f"(SELECT product_id FROM {CAT}.retail_silver.dim_products VERSION AS OF {products_version})"
    product_checks = (
        ("forecast_missing_products", f"{forecast_products} p", forecast_rows),
        ("forecast_unexpected_products", forecast_rows, f"{forecast_products} p"),
    )
    for name, left, right in product_checks:
        unmatched = scalar(f"SELECT COUNT(*) FROM {left} LEFT ANTI JOIN {right} ON p.product_id=f.product_id")
        add(name, "core", "PASS" if unmatched == 0 else "FAIL", unmatched, 0)
except Exception as error:
    add("forecast_curation_lineage", "core", "FAIL", "ERROR", "verified committed forecast inputs", type(error).__name__)

# COMMAND ----------

# DBTITLE 1,Validation Results with History & Exceptions
try:
    customers=scalar(f"SELECT COUNT(*) FROM {CAT}.retail_silver.dim_customers"); scored=scalar(f"SELECT COUNT(*) FROM {CAT}.retail_ml.churn_predictions")
    add("ml_customer_coverage","ml","PASS" if customers>0 and customers==scored else "FAIL",scored,customers)
except Exception as e: add("ml_customer_coverage","ml","FAIL","ERROR","customer count",type(e).__name__)
try:
    evaluation_data_identity(spark, CAT)
    add("score_curation_lineage", "ml", "PASS", True, True)
except Exception as error:
    add("score_curation_lineage", "ml", "FAIL", False, True, type(error).__name__)
if validate_optional:
    dbutils.widgets.text("deployed_source_revision", "", "Reviewed deployed source SHA-256")
    dbutils.widgets.text("evaluation_run_id", "", "Agent evaluation run ID")
    try:
        source_revision, evaluation_run_id = evaluation_identity(
            dbutils.widgets.get("deployed_source_revision").strip(),
            dbutils.widgets.get("evaluation_run_id").strip(),
        )
        data_identity = evaluation_data_identity(spark, CAT)
        quality_identity = evaluation_quality_identity(spark, CAT)
        # 05 replaces this snapshot as one invocation. Filtering by run ID
        # here would hide extraneous rows from the bounded completeness check.
        evaluations = (spark.table(f"{CAT}.retail_genai.evaluation_results")
                       .selectExpr("*", "date_format(evaluated_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS evaluated_at_utc")
                       .limit(len(EVALUATION_CASES) + 1).collect())
        # Preserve an explicit offset through classic Spark's Python boundary;
        # its default TIMESTAMP collector can return driver-local naive values.
        evaluations = [{**row.asDict(), "evaluated_at": datetime.fromisoformat(row.evaluated_at_utc)
                        if row.evaluated_at_utc is not None else None} for row in evaluations]
        receipts = spark.sql(f"""
            SELECT status, rows_written,
                   date_format(start_time, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS start_time_utc,
                   date_format(end_time, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS end_time_utc
            FROM {CAT}.retail_monitoring.pipeline_runs
            WHERE run_id = '{evaluation_run_id}' AND notebook = '05_genai_agent'
            LIMIT 2
        """).collect()
        receipt = receipts[0] if len(receipts) == 1 else None
        started = datetime.fromisoformat(receipt.start_time_utc) if receipt and receipt.start_time_utc else None
        finished = datetime.fromisoformat(receipt.end_time_utc) if receipt and receipt.end_time_utc else None
        passed = (
            receipt is not None and receipt.status == "SUCCEEDED"
            and receipt.rows_written == len(EVALUATION_CASES)
            and started is not None and fresh(finished, NOW)
            and verified_evaluation_rows(evaluations, NOW, source_revision, evaluation_run_id,
                                         *data_identity, *quality_identity)
            # A same-ID repair must not inherit cases from an earlier attempt.
            and all(started <= row["evaluated_at"] <= finished for row in evaluations)
            and evaluation_data_identity(spark, CAT) == data_identity
            and evaluation_quality_identity(spark, CAT) == quality_identity
        )
        add("agent_routing_eval", "genai", "PASS" if passed else "FAIL", passed, True,
            f"Evaluations: {len(evaluations)}; terminal receipts: {len(receipts)}")
    except Exception as exc:
        add("agent_routing_eval", "genai", "FAIL", "ERROR", True, type(exc).__name__)
else:
    add("agent_routing_eval", "genai", "SKIP", "manual task", "requested")
dbutils.widgets.text("stream_workflow_run_id", "", "Scheduled workflow run ID")
workflow_id = stream_workflow_id(dbutils.widgets.get("stream_workflow_run_id"))
# Standalone inspection can precede stream initialization. A workflow that
# already completed notebook 06 must have populated both downstream outputs.
if workflow_id:
    try:
        silver = scalar(f"SELECT COUNT(*) FROM {CAT}.retail_silver.fact_orders_realtime")
        add("realtime_silver_rows", "streaming", "PASS" if silver > 0 else "FAIL", silver, ">0")
    except Exception as error:
        add("realtime_silver_rows", "streaming", "FAIL", "ERROR", ">0", type(error).__name__)
missing_output = "FAIL" if workflow_id else "SKIP"
try:
    n = scalar(f"SELECT COUNT(*) FROM {CAT}.retail_gold.live_sales_minute")
    add("realtime_rows", "streaming", "PASS" if n > 0 else missing_output, n, ">0",
        "Check 06_realtime_streaming" if n == 0 else "")
except Exception as error:
    add("realtime_rows", "streaming", missing_output, "ERROR", ">0", type(error).__name__)
try:
    vols = [r.asDict() for r in spark.sql(f"SHOW VOLUMES IN {CAT}.retail_monitoring").collect()]
    has_vol = any((r.get("volume_name") or r.get("name")) == "retail_ai_files" for r in vols)
    add("uc_volume_retail_ai_files","free_edition","PASS" if has_vol else "FAIL",has_vol,True)
except Exception as e:
    add("uc_volume_retail_ai_files","free_edition","FAIL","ERROR",True,type(e).__name__)
try:
    rt = scalar(f"SELECT COUNT(*) FROM {CAT}.retail_bronze.realtime_order_events")
    ok_metrics = scalar(f"SELECT COUNT(*) FROM {CAT}.retail_monitoring.streaming_metrics WHERE stream_name='retail_orders_available_now' AND status='SUCCEEDED'")
    add("available_now_realtime_rows","streaming","PASS" if rt>0 else "FAIL",rt,">0")
    add("available_now_successful_microbatches","streaming","PASS" if ok_metrics>0 else "FAIL",ok_metrics,">0")
except Exception as e:
    add("available_now_streaming","streaming","FAIL","ERROR",">0",type(e).__name__)
if workflow_id:
    try:
        checkpoint = f"/Volumes/{CAT}/retail_monitoring/retail_ai_files/checkpoints/orders_available_now_v4"
        generation = dbutils.fs.head(f"{checkpoint}/_retail_generation", 64)
        attempts = spark.sql(f"""
        -- A summary is keyed only by invocation ID. Check identity across
        -- workflows and generations before bounding the returned attempts.
        WITH receipts AS (
            SELECT workflow_run_id, invocation_id, status, checkpoint_id, rows_written,
                   started_at, finished_at, COUNT(*) OVER (PARTITION BY invocation_id) AS copies
            FROM {CAT}.retail_monitoring.stream_executions
        ), recent AS (
        SELECT invocation_id, status, checkpoint_id, rows_written, copies, started_at, finished_at,
               COUNT_IF(started_at IS NULL) OVER (PARTITION BY workflow_run_id) AS undated,
               date_format(started_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS start_utc,
               date_format(finished_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS finish_utc,
               date_format(coalesce(started_at, finished_at), 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS attempt_at
        FROM receipts
        WHERE workflow_run_id = :id
        ORDER BY attempt_at DESC NULLS LAST LIMIT 2
        ), summaries AS (
            SELECT run_id, MAX(rows_written) AS confirmed_rows,
                   MAX(start_time) AS summary_start, MAX(end_time) AS summary_end
            FROM {CAT}.retail_monitoring.pipeline_runs
            WHERE notebook = '06_realtime_streaming'
            GROUP BY run_id
            HAVING COUNT(*) = 1 AND MAX(status) = 'SUCCEEDED'
        ), batches AS (
            -- Restrict to the two latest identities, retaining all their rows,
            -- including failed batches and receipts for other checkpoints.
            SELECT invocation_id AS metric_invocation, {COMMITTED_ROWS_SQL} AS committed
            FROM {CAT}.retail_monitoring.streaming_metrics
            WHERE invocation_id IN (SELECT invocation_id FROM recent)
            GROUP BY invocation_id
        )
        -- Keep a contradictory latest attempt in the result. Filtering it out
        -- would allow an older successful invocation to certify this workflow.
        SELECT invocation_id, checkpoint_id, rows_written, start_utc, finish_utc, attempt_at,
               CASE WHEN status = 'SUCCEEDED' AND confirmed_rows = rows_written
                         AND copies = 1 AND undated = 0
                         AND summary_start <= started_at AND summary_end BETWEEN started_at AND finished_at
                         AND rows_written = CASE WHEN metric_invocation IS NULL THEN 0 ELSE committed END
                    THEN 'SUCCEEDED' ELSE 'UNVERIFIED' END AS status
        FROM recent LEFT JOIN batches ON invocation_id = metric_invocation
        LEFT JOIN summaries ON invocation_id = run_id
        ORDER BY attempt_at DESC NULLS LAST
        """, args={"id": workflow_id, "generation": generation}).collect()
        # Keep the UTC offset across collection, even on non-UTC Python drivers.
        attempts = [Row(invocation_id=row.invocation_id, status=row.status, checkpoint_id=row.checkpoint_id,
                        rows_written=row.rows_written,
                        started_at=datetime.fromisoformat(row.start_utc) if row.start_utc else None,
                        finished_at=datetime.fromisoformat(row.finish_utc) if row.finish_utc else None,
                        attempt_at=datetime.fromisoformat(row.attempt_at) if row.attempt_at else None)
                    for row in attempts]
        completed = verified_stream_attempt(attempts, generation)
        add("current_available_now_invocation", "streaming",
            "PASS" if completed else "FAIL", completed, True)
    except Exception as error:
        add("current_available_now_invocation", "streaming", "FAIL", False, True, type(error).__name__)

if validate_optional:
    for obj in ["orders_bronze_stream","orders_silver_stream","live_sales_minute_pipeline"]:
        fq=f"{CAT}.retail_realtime.{obj}"
        try:
            if spark.catalog.tableExists(fq):
                n=scalar(f"SELECT COUNT(*) FROM {fq}")
                add(f"lakeflow:{obj}","lakeflow","PASS" if n>0 else "FAIL",n,">0")
            else:
                add(f"lakeflow:{obj}","lakeflow","FAIL",False,"table exists","Requested managed output is missing.")
        except Exception as e:
            add(f"lakeflow:{obj}","lakeflow","FAIL","ERROR",">0",type(e).__name__)
else:
    add("managed_lakeflow", "lakeflow", "SKIP", "manual pipeline", "requested")

res=spark.createDataFrame(checks)

# Write to latest and history tables
spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.validation_results_latest (check_name STRING, category STRING, status STRING, actual_value STRING, expected_value STRING, detail STRING, run_id STRING, evaluated_at TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.validation_results_history (check_name STRING, category STRING, status STRING, actual_value STRING, expected_value STRING, detail STRING, run_id STRING, evaluated_at TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.logRetentionDuration' = 'interval 30 days')")

res.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{CAT}.retail_monitoring.validation_results_latest")
res.write.format("delta").mode("append").saveAsTable(f"{CAT}.retail_monitoring.validation_results_history")

spark.sql(f"COMMENT ON TABLE {CAT}.retail_monitoring.validation_results_latest IS 'Latest E2E runtime validation results: object existence, referential integrity, financial consistency, ML coverage, and streaming checks'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_monitoring.validation_results_history IS 'Historical runtime validation results for trend analysis across multiple runs'")
counts={r['status']:r['count'] for r in res.groupBy('status').count().collect()}
print(f"PASS={counts.get('PASS',0)} | FAIL={counts.get('FAIL',0)} | SKIP={counts.get('SKIP',0)}")
validation_status = 'FAILED' if counts.get('FAIL',0)>0 else 'SUCCEEDED'
validation_finished = datetime.now(timezone.utc)
_val_duration = round((validation_finished - NOW_UTC).total_seconds(), 2)
run_df = spark.createDataFrame([(RUN_ID,'07_runtime_validation','validation',validation_status,int(len(checks)),NOW_UTC,validation_finished,_val_duration,PROJECT_VERSION,'free-edition',
                                 '' if validation_status=='SUCCEEDED' else 'One or more runtime validation checks failed')],
    ['run_id','notebook','layer','status','rows_written','start_time','end_time','duration_seconds','project_version','environment','error_message'])
run_df.write.format('delta').mode('append').saveAsTable(f"{CAT}.retail_monitoring.pipeline_runs")
display(res.orderBy('status','category','check_name'))
# CRITICAL: Raise exception for critical failures (core referential integrity, FK violations, reconciliation)
critical_categories = {'core', 'objects', 'free_edition', 'ml', 'streaming'}
if validate_optional:
    critical_categories.update({'genai', 'lakeflow'})
critical_failures = [r for r in checks if r.status == 'FAIL' and r.category in critical_categories]

if critical_failures:
    print("\n" + "="*60)
    print("❌ CRITICAL VALIDATION FAILURES - PIPELINE BLOCKED")
    print("="*60)
    for cf in critical_failures[:10]:  # Show first 10
        print(f"  • {cf.check_name}: expected {cf.expected_value}, got {cf.actual_value}")
    if len(critical_failures) > 10:
        print(f"  • ... and {len(critical_failures)-10} more critical failures")
    raise ValueError(f"Pipeline halted: {len(critical_failures)} critical validation failure(s) detected. Fix data integrity issues before proceeding.")

if counts.get('FAIL',0)>0: print("⚠ Runtime validation found non-critical failures; inspect before presenting.")
else: print("✅ All executed runtime checks passed.")
