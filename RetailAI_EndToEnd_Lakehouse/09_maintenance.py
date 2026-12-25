# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 09 · Weekly maintenance of owned Delta tables
# MAGIC The scheduled job checks eligibility after validation. The default performs maintenance on Sunday
# MAGIC in America/Chicago. Inspect mode reports file counts and sizes without changing any table.
# MAGIC Compaction requires at least eight files averaging at most 32 MiB at preflight and immediately before OPTIMIZE.
# MAGIC Streaming maintenance defers ambiguous workflow or microbatch retries. Retry timing and batch counts must agree. It rechecks landing names and the terminal offset after inspecting writers.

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

# The notebook owns the live streaming metric too, after checkpoint review.
# The standalone SQL inventory intentionally omits that optional target.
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

# DBTITLE 1,Inspect and Maintain Owned Delta Tables
from datetime import datetime, timezone
from time import perf_counter
from zoneinfo import ZoneInfo
from retail_stream_recovery import COMMITTED_ROWS_SQL
from retail_stream_policy import certified_checkpoint_end, committed_source_offset, landing_backlog, processed_landing_files

maintenance_modes = ["weekly", "inspect", "execute"]
dbutils.widgets.dropdown("maintenance_mode", "weekly", maintenance_modes, "Maintenance mode")
dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")
dbutils.widgets.dropdown("verified_consumer_retention", "false", ["false", "true"], "Operator confirms consumer recovery window")
consumer_retention_verified = dbutils.widgets.get("verified_consumer_retention") == "true"
mode = dbutils.widgets.get("maintenance_mode")
if mode not in maintenance_modes:
    raise ValueError("Unknown Retail maintenance mode. Use weekly, inspect, or execute.")
report_row_counts = dbutils.widgets.get("report_row_counts") == "true"
local_day = datetime.now(ZoneInfo("America/Chicago"))
if mode == "weekly" and local_day.weekday() != 6:
    dbutils.notebook.exit("Weekly maintenance is due on Sunday in America/Chicago.")

checkpoint_path = f"/Volumes/{CAT}/retail_monitoring/retail_ai_files/checkpoints/orders_available_now_v4"
streaming_table = f"{CAT}.retail_gold.live_sales_minute"
def streaming_recovery_eligible():
    streaming_eligible = False
    try:
        latest_commit = certified_checkpoint_end(dbutils.fs.ls(f"{checkpoint_path}/commits"),
                                                 dbutils.fs.ls(f"{checkpoint_path}/offsets"))
        committed_at = datetime.fromtimestamp(latest_commit.modificationTime / 1000, timezone.utc)
        age_hours = (datetime.now(timezone.utc) - committed_at).total_seconds() / 3600
        print(f"AvailableNow latest committed microbatch: {latest_commit.name}, age: {age_hours:.1f} hours")
        read_limit = 1024 * 1024

        def read_checkpoint(path):
            content = dbutils.fs.head(path, read_limit)
            if len(content.encode("utf-8")) >= read_limit:
                raise ValueError("Checkpoint log exceeds the bounded maintenance inspection size.")
            return content

        offset_path = f"{checkpoint_path}/offsets/{latest_commit.name}"
        offset_contents = read_checkpoint(offset_path)
        committed_offset = committed_source_offset(offset_contents)
        source_path = f"{checkpoint_path}/sources/0"
        source_logs = [file.name for file in dbutils.fs.ls(source_path)]
        incoming = f"/Volumes/{CAT}/retail_monitoring/retail_ai_files/incoming_orders"
        processed = processed_landing_files(
            committed_offset, source_logs, lambda name: read_checkpoint(f"{source_path}/{name}"),
            expected_parent=incoming,
        )
        generation = dbutils.fs.head(f"{checkpoint_path}/_retail_generation", 64)
        if not re.fullmatch(r"[0-9a-f]{32}", generation):
            raise ValueError("Checkpoint generation is missing or invalid.")
        landed = {entry.name for entry in dbutils.fs.ls(incoming)}
        # Lakeflow reads the raw landing files independently. Maintenance keeps
        # those files and their consumer checkpoints outside directory cleanup.
        approved = spark.sql(f"""
        SELECT business_date FROM {CAT}.retail_monitoring.ingestion_manifest
        WHERE status='CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
        """).collect()
        missing = sum(f"orders_{row.business_date}.json" not in landed for row in approved)
        uncommitted_files = landing_backlog(landed, processed)
        unresolved = spark.sql(f"""
        WITH receipts AS (
            SELECT *, count(*) OVER (PARTITION BY invocation_id, microbatch_id) AS copies
            FROM {CAT}.retail_monitoring.streaming_metrics WHERE checkpoint_id = :generation
        )
        SELECT COUNT(*) AS count FROM receipts f
        WHERE f.status = 'FAILED'
          AND NOT EXISTS (
            SELECT 1 FROM receipts s
            WHERE s.checkpoint_id = f.checkpoint_id AND s.microbatch_id = f.microbatch_id
              AND f.copies = 1 AND s.copies = 1 AND s.microbatch_id >= 0 AND s.bronze_rows >= 0
              AND f.stream_name = 'retail_orders_available_now' AND s.stream_name = f.stream_name
              AND f.invocation_id RLIKE '^[0-9a-f]{{32}}$' AND s.invocation_id RLIKE '^[0-9a-f]{{32}}$'
              AND s.invocation_id <> f.invocation_id AND s.status = 'SUCCEEDED'
              AND f.batch_started_at <= f.batch_finished_at AND s.batch_started_at >= f.batch_finished_at
              AND s.batch_finished_at > f.batch_finished_at
              AND s.batch_finished_at BETWEEN s.batch_started_at AND current_timestamp()
          )
        """, args={"generation": generation}).first()["count"]
        # A scheduled retry can supersede a stranded attempt only with an
        # unambiguous terminal receipt. Never infer an interactive session ended.
        active_attempts = spark.sql(f"""
        WITH summaries AS (
            SELECT run_id, MAX(rows_written) AS confirmed_rows,
                   MAX(start_time) AS summary_start, MAX(end_time) AS summary_end
            FROM {CAT}.retail_monitoring.pipeline_runs
            WHERE notebook = '06_realtime_streaming'
            GROUP BY run_id
            HAVING COUNT(*) = 1 AND MAX(status) = 'SUCCEEDED'
        ), batches AS (
            SELECT invocation_id, {COMMITTED_ROWS_SQL} AS committed
            FROM {CAT}.retail_monitoring.streaming_metrics
            GROUP BY invocation_id
        ), attempts AS (
            -- Check identities and workflow order before selecting the checkpoint.
            SELECT workflow_run_id, invocation_id, checkpoint_id, status, started_at, finished_at, rows_written,
                   COUNT_IF(started_at IS NULL) OVER (PARTITION BY workflow_run_id) AS undated,
                   MAX(started_at) OVER (PARTITION BY workflow_run_id) AS latest_start,
                   COUNT(*) OVER (PARTITION BY workflow_run_id, started_at) AS same_start,
                   COUNT(*) OVER (PARTITION BY invocation_id) AS same_id
            FROM {CAT}.retail_monitoring.stream_executions
        )
        SELECT COUNT(*) AS count
        FROM attempts a
        WHERE a.checkpoint_id = :generation AND a.status = 'RUNNING'
          AND NOT EXISTS (
            SELECT 1 FROM attempts b
            JOIN summaries s ON s.run_id = b.invocation_id AND s.confirmed_rows = b.rows_written
            LEFT JOIN batches m ON m.invocation_id = b.invocation_id
            WHERE b.rows_written = CASE WHEN m.invocation_id IS NULL THEN 0 ELSE m.committed END
              AND b.workflow_run_id = a.workflow_run_id AND b.workflow_run_id RLIKE '^[1-9][0-9]{{0,18}}$'
              AND try_cast(b.workflow_run_id AS BIGINT) IS NOT NULL
              AND s.summary_start <= b.started_at AND s.summary_end BETWEEN b.started_at AND b.finished_at
              AND b.checkpoint_id = a.checkpoint_id AND b.undated = 0
              AND a.finished_at IS NULL AND a.rows_written IS NULL
              AND a.same_id = 1 AND a.invocation_id RLIKE '^[0-9a-f]{{32}}$'
              AND b.same_id = 1 AND b.invocation_id RLIKE '^[0-9a-f]{{32}}$'
              AND b.invocation_id <> a.invocation_id AND b.started_at > a.started_at
              AND b.started_at = b.latest_start AND b.same_start = 1
              AND b.status = 'SUCCEEDED' AND b.rows_written >= 0
              AND b.finished_at BETWEEN b.started_at AND current_timestamp()
          )
        """, args={"generation": generation}).first()["count"]
        landed_readback = {entry.name for entry in dbutils.fs.ls(incoming)}
        offset_readback = read_checkpoint(offset_path)
        latest_readback = certified_checkpoint_end(dbutils.fs.ls(f"{checkpoint_path}/commits"),
                                                   dbutils.fs.ls(f"{checkpoint_path}/offsets"))
        generation_readback = dbutils.fs.head(f"{checkpoint_path}/_retail_generation", 64)
        streaming_eligible = (
            0 <= age_hours < 168 and latest_readback.name == latest_commit.name
            and latest_readback.modificationTime == latest_commit.modificationTime
            and landed_readback == landed and offset_readback == offset_contents
            and generation_readback == generation and active_attempts == 0
            and unresolved == 0 and missing == 0 and not uncommitted_files
        )
        print(f"Streaming maintenance eligibility={streaming_eligible}, unresolved batches={unresolved}, "
              f"missing landings={missing}, landed but uncommitted files={len(uncommitted_files)}")
    except Exception as exc:
        print(f"Streaming maintenance eligibility unavailable: {type(exc).__name__}. Other owned tables can proceed.")

    return streaming_eligible


def validate_delta_detail(detail, table_fqn):
    if detail is None or getattr(detail, "format", None) != "delta":
        raise RuntimeError(f"Expected an owned Delta table: {table_fqn}")
    identity = getattr(detail, "id", None)
    if not isinstance(identity, str) or not re.fullmatch(
        r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", identity
    ) or identity == "00000000-0000-0000-0000-000000000000":
        raise RuntimeError(f"Invalid physical Delta identity: {table_fqn}")
    files, size = detail.numFiles, detail.sizeInBytes
    if type(files) is not int or type(size) is not int or min(files, size) < 0 or bool(files) != bool(size):
        raise RuntimeError(f"Inconsistent Delta file metadata: {table_fqn}")
    return detail


def check_mutation_target(table_fqn, expected, streaming_table):
    if table_fqn == streaming_table and not streaming_recovery_eligible():
        return None
    current = validate_delta_detail(spark.sql(f"DESCRIBE DETAIL {table_fqn}").first(), table_fqn)
    if current.id.lower() != expected.id.lower():
        raise RuntimeError(f"Physical Delta table changed since preflight: {table_fqn}")
    return current


def compaction_due(detail):
    return detail.numFiles >= 8 and detail.sizeInBytes <= detail.numFiles * 32 * 1024 * 1024


def maintain_table(table_fqn, detail, mode, streaming_table, streaming_eligible, consumer_retention_verified):
    """Compaction and deletion each require a fresh identity and stream check."""
    if mode == "inspect":
        return []
    if table_fqn == streaming_table and not streaming_eligible:
        print(f"{table_fqn}: maintenance deferred until its streaming recovery checks pass")
        return []
    actions = []
    if compaction_due(detail):
        current = check_mutation_target(table_fqn, detail, streaming_table)
        if current is None:
            return actions
        if compaction_due(current):
            spark.sql(f"OPTIMIZE {table_fqn}").collect()
            actions.append("OPTIMIZE")
    if consumer_retention_verified:
        if check_mutation_target(table_fqn, detail, streaming_table) is None:
            return actions
        spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS").collect()
        actions.append("VACUUM")
    else:
        print(f"{table_fqn}: VACUUM skipped; operator confirmation missing")
    return actions


def describe_maintenance_table(table_fqn, mode, streaming_table, streaming_eligible):
    if table_fqn == streaming_table and mode != "inspect" and not streaming_eligible:
        print(f"{table_fqn}: maintenance deferred until its streaming recovery checks pass")
        return None
    try:
        return validate_delta_detail(spark.sql(f"DESCRIBE DETAIL {table_fqn}").first(), table_fqn)
    except Exception as error:
        if table_fqn != streaming_table:
            raise
        print(f"{table_fqn}: metadata unavailable ({type(error).__name__}); continuing other tables")
        return None


def preflight_tables(tables, mode, streaming_table, streaming_eligible):
    checked = []
    identities = set()
    for table_fqn in tables:
        detail = describe_maintenance_table(table_fqn, mode, streaming_table, streaming_eligible)
        if detail is not None:
            identity = detail.id.lower()
            if identity in identities:
                raise RuntimeError("Several maintenance targets refer to the same physical Delta table.")
            identities.add(identity)
            checked.append((table_fqn, detail))
    return checked


streaming_eligible = mode != "inspect" and streaming_recovery_eligible()
preflight = preflight_tables(TABLES, mode, streaming_table, streaming_eligible)
for table_fqn, detail in preflight:
    started = perf_counter()
    print(f"{table_fqn}: files={detail.numFiles:,}, bytes={detail.sizeInBytes:,}")
    actions = maintain_table(table_fqn, detail, mode, streaming_table, streaming_eligible, consumer_retention_verified)
    print(f"{table_fqn}: actions={','.join(actions) or 'none'}")
    if report_row_counts:
        print(f"{table_fqn}: rows={spark.table(table_fqn).count():,}")
    print(f"{table_fqn}: duration={perf_counter() - started:.2f}s")

print(f"Maintenance mode {mode} complete for {len(preflight)} eligible owned Delta tables.")
