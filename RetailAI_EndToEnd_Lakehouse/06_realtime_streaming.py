# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 06 · Free Edition Near-Real-Time Streaming — AvailableNow
# MAGIC ### Unity Catalog landing files → Structured Streaming → Bronze → Silver → Gold → monitoring
# MAGIC 
# MAGIC This notebook is designed for **Databricks Free Edition/serverless compute**. It does **not** use `processingTime` or an unbounded notebook stream. Each run:
# MAGIC 
# MAGIC 1. Generates a finite batch of realistic order events into a Unity Catalog Volume.
# MAGIC 2. Reads only files not already processed by the persistent streaming checkpoint.
# MAGIC 3. Uses `Trigger.AvailableNow()` to process all currently available events and exit.
# MAGIC 4. Uses retry-safe Delta `MERGE` operations for Bronze/Silver and recomputes affected Gold minute/channel keys.
# MAGIC 5. Records streaming health metrics.
# MAGIC 
# MAGIC The job uses a stable UTC date for its landing file. Interactive runs may provide a batch ID to replay that file, or omit it to simulate new orders. The separate Lakeflow pipeline can be run on demand.
# MAGIC
# MAGIC Each invocation must have at most one successful receipt per batch and no conflicting metrics. An AvailableNow completion receipt must match the committed microbatch row count even after a lost acknowledgement. Investigate mismatches with the summary and per-invocation metrics before repair.
# MAGIC
# MAGIC **Versioned migration boundary:** this active notebook retains the v1 monetary/status contract and its checkpoint. The shared v2 candidate uses retained Bronze history, exact Decimal USD amounts and explicit non-Cancelled pre-refund measures. Run the separate read-only `retail_stream_reconciliation.prepare_stream_candidate` plan and obtain native preparation/cutover approval as described in `docs/RETAIL_REALTIME_PARITY.md`; this notebook does not switch readers or repair historical sinks automatically.

# COMMAND ----------

# DBTITLE 1,Streaming Setup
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

from pyspark.sql import functions as F, types as T
from datetime import date, datetime, time as clock_time, timedelta, timezone
from pyspark.sql import Window
import json
import time, uuid

from retail_realtime_sales import EVENT_PAYLOAD_COLUMNS, minute_sales_fields, order_net_revenue, order_state_rank
from retail_stream_policy import landing_recovery_date, stream_workflow_id

AVAILABLE_ORDER_STATE_RANK = order_state_rank("b")
AVAILABLE_ORDER_NET = order_net_revenue("c")
AVAILABLE_MINUTE_FIELDS = minute_sales_fields("f")

spark.conf.set("spark.sql.session.timeZone", "UTC")
_stream_start = datetime.now(timezone.utc)
STREAM_NAME = "retail_orders_available_now"
FILE_VOLUME = "retail_ai_files"
VOLUME_ROOT = f"/Volumes/{CAT}/retail_monitoring/{FILE_VOLUME}"
INPUT_PATH = f"{VOLUME_ROOT}/incoming_orders"
CHECKPOINT = f"{VOLUME_ROOT}/checkpoints/orders_available_now_v4"
dbutils.widgets.text("events_per_run", "500", "New events this run")
EVENTS_PER_RUN = max(10, min(5000, int(dbutils.widgets.get("events_per_run"))))
dbutils.widgets.text("stream_workflow_run_id", "", "Scheduled workflow run ID")
WORKFLOW_RUN_ID = stream_workflow_id(dbutils.widgets.get("stream_workflow_run_id"))

dbutils.widgets.dropdown("recover_missing_dates", "false", ["false", "true"], "Recover missing scheduled dates")
RUN_ID = uuid.uuid4().hex
RUN_TOKEN = dbutils.widgets.get("event_batch_id").strip() or RUN_ID
if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", RUN_TOKEN):
    raise ValueError("Landing batch ID may contain letters, digits, hyphens, and underscores.")
through = landing_recovery_date(dbutils.widgets.get("recover_missing_dates"), RUN_TOKEN, _stream_start.date())
recover = through is not None
try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.retail_monitoring.{FILE_VOLUME} COMMENT 'Retail AI Free Edition landing files and streaming checkpoints'")
except Exception as e:
    raise RuntimeError(f"A writable Unity Catalog volume is required ({type(e).__name__}). Run 00_setup or check permission to create {CAT}.retail_monitoring.{FILE_VOLUME}.") from None
dbutils.widgets.text("event_batch_id", "", "Landing batch ID")
print(f"Catalog={CAT} | mode=AvailableNow | events_this_run={EVENTS_PER_RUN}")
print(f"Input={INPUT_PATH}")
print(f"Checkpoint={CHECKPOINT}")

# COMMAND ----------

# DBTITLE 1,Identify Checkpoint Generation and Audit Tables
# Match the exact token written at creation. Stripping a bounded read can hide a truncated marker.
dbutils.fs.mkdirs(CHECKPOINT)
generation_file = f"{CHECKPOINT}/_retail_generation"
if not any(file.name == "_retail_generation" for file in dbutils.fs.ls(CHECKPOINT)):
    dbutils.fs.put(generation_file, uuid.uuid4().hex, overwrite=False)
CHECKPOINT_ID = dbutils.fs.head(generation_file, 64)
if not re.fullmatch(r"[0-9a-f]{32}", CHECKPOINT_ID):
    raise RuntimeError("Unexpected AvailableNow checkpoint generation identifier.")

audit_fields = {
    "checkpoint_id": "STRING", "invocation_id": "STRING", "valid_rows": "BIGINT",
    "rejected_rows": "BIGINT", "malformed_rows": "BIGINT", "corrupt_files": "BIGINT",
    "duplicate_rows": "BIGINT", "previously_committed_rows": "BIGINT", "recovered_rows": "BIGINT",
    "quarantined_rows": "BIGINT",
}
metrics_table = f"{CAT}.retail_monitoring.streaming_metrics"
metrics_columns = set(spark.table(metrics_table).columns)
missing_fields = [f"{column} {kind}" for column, kind in audit_fields.items() if column not in metrics_columns]
if missing_fields:
    spark.sql(f"ALTER TABLE {metrics_table} ADD COLUMNS ({', '.join(missing_fields)})")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.streaming_quarantine (
    checkpoint_id STRING, microbatch_id BIGINT, source_file STRING, reason STRING, rejected_rows BIGINT
) USING DELTA
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.stream_executions (
    workflow_run_id STRING, invocation_id STRING, checkpoint_id STRING, status STRING,
    rows_written BIGINT, finished_at TIMESTAMP, started_at TIMESTAMP
) USING DELTA
""")

executions_table = f"{CAT}.retail_monitoring.stream_executions"
if "started_at" not in spark.table(executions_table).columns:
    spark.sql(f"ALTER TABLE {executions_table} ADD COLUMNS (started_at TIMESTAMP)")
execution_identity = {"workflow": WORKFLOW_RUN_ID, "invocation": RUN_ID, "checkpoint": CHECKPOINT_ID}

# COMMAND ----------

# DBTITLE 1,Streaming Target Tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_bronze.realtime_order_events (
  event_id STRING, order_id STRING, customer_id STRING, store_id STRING,
  event_time TIMESTAMP, channel STRING, order_total DOUBLE, discount_amount DOUBLE,
  tax_amount DOUBLE, status STRING, source STRING, _microbatch_id LONG, _ingestion_ts TIMESTAMP
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
""")
bronze_table = f"{CAT}.retail_bronze.realtime_order_events"
if "_checkpoint_id" not in spark.table(bronze_table).columns:
    spark.sql(f"ALTER TABLE {bronze_table} ADD COLUMNS (_checkpoint_id STRING)")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_bronze.realtime_order_events IS 'Bronze landing for realtime order events ingested via AvailableNow streaming from UC Volume'")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_silver.fact_orders_realtime (
  order_id STRING, customer_id STRING, store_id STRING, event_time TIMESTAMP,
  channel STRING, order_total DOUBLE, discount_amount DOUBLE, tax_amount DOUBLE,
  net_revenue DOUBLE, order_status STRING, source STRING, _microbatch_id LONG, _processed_at TIMESTAMP
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
""")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_silver.fact_orders_realtime IS 'Silver typed realtime order facts with computed net_revenue, upserted via MERGE'")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_gold.live_sales_minute (
  event_minute TIMESTAMP, channel STRING, order_count LONG, unique_customers LONG,
  gross_sales DOUBLE, discounts DOUBLE, revenue DOUBLE, avg_order_value DOUBLE,
  last_updated TIMESTAMP
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
""")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_gold.live_sales_minute IS 'Gold minute-level realtime sales KPIs by channel, upserted via MERGE on (event_minute, channel)'")
print("Real-time target tables ready.")

# COMMAND ----------

dbutils.fs.mkdirs(INPUT_PATH)
landing_tokens = [RUN_TOKEN]
if recover:
    # File metadata stays in Spark; only the seven missing dates reach the driver.
    published = spark.sql(f"""
    WITH landed AS (
      SELECT DISTINCT regexp_extract(path, '[^/]+$', 0) AS filename
      FROM read_files('{INPUT_PATH}/', format => 'binaryFile')
    ), eligible AS (
      SELECT DISTINCT business_date
      FROM {CAT}.retail_monitoring.ingestion_manifest
      WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
        AND business_date <= :through
    )
    SELECT business_date FROM eligible e LEFT ANTI JOIN landed l
      ON l.filename = concat('orders_', cast(e.business_date AS STRING), '.json')
    ORDER BY business_date LIMIT 7
    """, args={"through": through}).collect()
    landing_tokens = [row.business_date.isoformat() for row in published]
    print(f"Scheduled landing recovery through {through}: {landing_tokens}")

def land_events(batch_token):
    landing_file = f"orders_{batch_token}.json"
    # A direct file check avoids materializing a directory inventory. Only an
    # explicit missing-file error permits creation; permission failures propagate.
    try:
        dbutils.fs.head(f"{INPUT_PATH}/{landing_file}", 1)
    except Exception as error:
        if not any(marker in str(error) for marker in ("FileNotFoundException", "PATH_NOT_FOUND", "RESOURCE_DOES_NOT_EXIST")):
            raise
    else:
        print(f"Reusing previously landed batch {batch_token}")
        return
    event_time = datetime.now(timezone.utc)
    if recover:
        event_date = date.fromisoformat(batch_token)
        # Past dates use a stable time on their event date. Current events
        # still describe a finite near-real-time observation.
        if event_date < event_time.date():
            event_time = datetime.combine(event_date, clock_time(hour=22), timezone.utc)
    events = []
    for seq in range(EVENTS_PER_RUN):
        suffix = f"{batch_token}_{seq:06d}"
        order_total = round(25 + seq * 0.37, 2)
        discount = round((seq % 10) / 100 * order_total, 2)
        events.append(json.dumps({
            "event_id": f"RTEVT_{suffix}", "order_id": f"RTORD_{suffix}",
            "customer_id": f"C{seq+1:07d}", "store_id": f"STR{seq%50+1:04d}",
            "event_time": (event_time-timedelta(seconds=seq%60)).isoformat(timespec="milliseconds"),
            "channel": ("web", "mobile", "store")[seq%3], "order_total": order_total,
            "discount_amount": discount, "tax_amount": round(0.08 * (order_total-discount), 2),
            "status": "Completed", "source": "free_edition_file_demo",
        }))
    dbutils.fs.put(f"{INPUT_PATH}/{landing_file}", "\n".join(events) + "\n", overwrite=False)
    print(f"Landed {len(events)} source events for {batch_token}")

for landing_token in landing_tokens:
    land_events(landing_token)

# COMMAND ----------

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), False), T.StructField("order_id", T.StringType(), False),
    T.StructField("customer_id", T.StringType(), True), T.StructField("store_id", T.StringType(), True),
    T.StructField("event_time", T.TimestampType(), False), T.StructField("channel", T.StringType(), False),
    T.StructField("order_total", T.DoubleType(), False), T.StructField("discount_amount", T.DoubleType(), False),
    T.StructField("tax_amount", T.DoubleType(), False), T.StructField("status", T.StringType(), False), T.StructField("source", T.StringType(), False),
    T.StructField("_corrupt_record", T.StringType(), True),
])
stream_events = (spark.readStream.schema(EVENT_SCHEMA)
                 .option("maxFilesPerTrigger", 100)
                 .option("maxFileAge", "3650d")
                 .json(INPUT_PATH)
                 .select("*", F.col("_metadata.file_path").alias("_landing_file")))
print("Structured Streaming file source defined with an explicit schema.")

# COMMAND ----------

# DBTITLE 1,Microbatch Processor (Optimized)
def write_metrics(session, batch_id, counters, started_at, started, lag, status, message):
    columns = {
        "stream_name": ":stream", "microbatch_id": ":batch", "input_rows": ":attempted",
        "bronze_rows": ":inserted", "silver_rows": ":silver",
        "batch_started_at": ":started", "batch_finished_at": "current_timestamp()",
        "processing_ms": ":duration", "event_lag_seconds": "CAST(:lag AS DOUBLE)",
        "status": ":status", "error_message": ":message", "checkpoint_id": ":checkpoint",
        "invocation_id": ":invocation", "valid_rows": ":valid", "rejected_rows": ":rejected",
        "malformed_rows": ":malformed", "corrupt_files": ":corrupt",
        "duplicate_rows": ":duplicates", "previously_committed_rows": ":previously_committed",
        "recovered_rows": ":recovered", "quarantined_rows": ":quarantined",
    }
    values = dict(counters, stream=STREAM_NAME, batch=int(batch_id), started=started_at, lag=lag,
                  status=status, message=message, duration=int((time.perf_counter() - started) * 1000),
                  checkpoint=CHECKPOINT_ID, invocation=RUN_ID)
    projection = ", ".join(f"{expression} AS {column}" for column, expression in columns.items())
    assignments = ", ".join(f"t.{column} = s.{column}" for column in columns)
    sources = ", ".join(f"s.{column}" for column in columns)
    session.sql(f"""
    MERGE INTO {CAT}.retail_monitoring.streaming_metrics t USING (SELECT {projection}) s
    ON t.stream_name = s.stream_name AND t.checkpoint_id = s.checkpoint_id
       AND t.microbatch_id = s.microbatch_id AND t.invocation_id = s.invocation_id
    WHEN MATCHED THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """, args=values)


def classify_event_rows(batch_df):
    valid_event = F.expr(
        "length(trim(event_id)) > 0 AND length(trim(order_id)) > 0 AND event_time IS NOT NULL "
        "AND channel IN ('web', 'mobile', 'store') AND order_total > 0 "
        "AND order_total < double('Infinity') AND discount_amount BETWEEN 0 AND order_total "
        "AND tax_amount >= 0 AND tax_amount < double('Infinity') "
        "AND length(trim(status)) > 0 AND length(trim(source)) > 0"
    )
    return batch_df.withColumn(
        "_rejection_reason",
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_JSON"))
         .when(~F.coalesce(valid_event, F.lit(False)), F.lit("INVALID_EVENT"))
    )


def verify_event_id_contract(session):
    """Reject ambiguous IDs before Bronze or downstream serving writes."""
    payload = EVENT_PAYLOAD_COLUMNS
    incoming = ", ".join(payload)
    stored = ", ".join(f"b.{name}" for name in payload)
    submitted = ", ".join(f"s.{name}" for name in payload)
    conflict = session.sql(f"""
        SELECT event_id FROM _rt_event_input
        GROUP BY event_id
        HAVING COUNT(DISTINCT STRUCT({incoming})) > 1
        LIMIT 1
    """).first()
    if conflict is not None:
        raise RuntimeError("Conflicting payloads share an incoming event ID; streaming publication blocked.")
    conflict = session.sql(f"""
        SELECT b.event_id
        FROM {CAT}.retail_bronze.realtime_order_events b
        JOIN (SELECT DISTINCT event_id, {incoming} FROM _rt_event_input) s
          ON b.event_id = s.event_id
        GROUP BY b.event_id
        HAVING COUNT(*) > 1 OR COUNT_IF(NOT (STRUCT({stored}) <=> STRUCT({submitted}))) > 0
        LIMIT 1
    """).first()
    if conflict is not None:
        raise RuntimeError("Incoming event identity conflicts with retained Bronze history; streaming publication blocked.")


def process_microbatch(batch_df, batch_id):
    session = batch_df.sparkSession
    started = time.perf_counter()
    started_at = datetime.now(timezone.utc)
    counters = dict.fromkeys(
        ("attempted", "valid", "inserted", "silver", "rejected", "malformed", "corrupt",
         "duplicates", "previously_committed", "recovered", "quarantined"), 0
    )
    try:
        classified = classify_event_rows(batch_df)
        stats = classified.agg(
            F.count("*").alias("attempted"),
            F.count("_rejection_reason").alias("rejected"),
            F.count("_corrupt_record").alias("malformed"),
            F.countDistinct(F.when(F.col("_corrupt_record").isNotNull(), F.col("_landing_file"))).alias("corrupt"),
            F.countDistinct(F.when(F.col("_rejection_reason").isNull(), F.col("event_id"))).alias("valid"),
            F.max(F.when(F.col("_rejection_reason").isNull(), F.unix_micros("event_time"))).alias("latest_event_epoch_us")
        ).first()
        counters.update({key: stats[key] for key in ("attempted", "rejected", "malformed", "corrupt", "valid")})
        if not counters["attempted"]:
            return
        counters["duplicates"] = counters["attempted"] - counters["rejected"] - counters["valid"]
        if counters["rejected"]:
            (classified.where("_rejection_reason IS NOT NULL").groupBy("_landing_file", "_rejection_reason")
             .count().createOrReplaceTempView("_rt_quarantine"))
            session.sql(f"""
            MERGE INTO {CAT}.retail_monitoring.streaming_quarantine t USING (
              SELECT :checkpoint AS checkpoint_id, :batch AS microbatch_id, _landing_file AS source_file,
                     _rejection_reason AS reason, count AS rejected_rows FROM _rt_quarantine
            ) s ON t.checkpoint_id = s.checkpoint_id AND t.microbatch_id = s.microbatch_id
                AND t.source_file <=> s.source_file AND t.reason = s.reason
            WHEN MATCHED THEN UPDATE SET t.rejected_rows = s.rejected_rows
            WHEN NOT MATCHED THEN INSERT (checkpoint_id, microbatch_id, source_file, reason, rejected_rows)
            VALUES (s.checkpoint_id, s.microbatch_id, s.source_file, s.reason, s.rejected_rows)
            """, args={"checkpoint": CHECKPOINT_ID, "batch": int(batch_id)})
            counters["quarantined"] = counters["rejected"]
        if not counters["valid"]:
            write_metrics(session, batch_id, counters, started_at, started, None, "SUCCEEDED", "")
            return
        incoming = (classified.where("_rejection_reason IS NULL")
            .drop("_rejection_reason", "_landing_file", "_corrupt_record"))
        incoming.createOrReplaceTempView("_rt_event_input")
        verify_event_id_contract(session)
        staged = (incoming.dropDuplicates(["event_id"]).withColumn("_microbatch_id", F.lit(int(batch_id)))
            .withColumn("_ingestion_ts", F.current_timestamp()).withColumn("_checkpoint_id", F.lit(CHECKPOINT_ID)))
        staged.createOrReplaceTempView("_rt_bronze_batch")
        existing_events = session.sql(f"""
        SELECT COUNT(*) AS existing, COUNT_IF(b._microbatch_id = :batch AND b._checkpoint_id = :checkpoint) AS recovered
        FROM {CAT}.retail_bronze.realtime_order_events b
        JOIN _rt_bronze_batch s ON b.event_id = s.event_id
        """, args={"batch": int(batch_id), "checkpoint": CHECKPOINT_ID}).first()
        counters["recovered"] = existing_events.recovered
        counters["previously_committed"] = existing_events.existing - existing_events.recovered
        merge_result = session.sql(f"""
        MERGE INTO {CAT}.retail_bronze.realtime_order_events t
        USING _rt_bronze_batch s ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT (event_id, order_id, customer_id, store_id, event_time, channel,
            order_total, discount_amount, tax_amount, status, source, _microbatch_id, _ingestion_ts, _checkpoint_id)
        VALUES (s.event_id, s.order_id, s.customer_id, s.store_id, s.event_time, s.channel,
            s.order_total, s.discount_amount, s.tax_amount, s.status, s.source, s._microbatch_id, s._ingestion_ts, s._checkpoint_id)
        """).first()
        counters["inserted"] = int(merge_result["num_inserted_rows"])
        # Resolve the canonical winner over retained history for affected orders.
        # This is independent of microbatch boundaries and repairs equal-time ties.
        session.sql(f"""
        CREATE OR REPLACE TEMP VIEW _rt_silver_batch AS
        WITH ranked AS (
          SELECT b.*, {AVAILABLE_ORDER_STATE_RANK} AS candidate
          FROM {CAT}.retail_bronze.realtime_order_events b
          LEFT SEMI JOIN _rt_bronze_batch s ON b.order_id = s.order_id
        )
        SELECT order_id, customer_id, store_id, event_time, channel,
               order_total, discount_amount, tax_amount,
               {AVAILABLE_ORDER_NET} AS net_revenue,
               status AS order_status, source, _microbatch_id,
               current_timestamp() AS _processed_at
        FROM ranked c WHERE candidate = 1
        """)
        silver_result = session.sql(f"""
        MERGE INTO {CAT}.retail_silver.fact_orders_realtime t
        USING _rt_silver_batch s ON t.order_id = s.order_id
        WHEN MATCHED AND (
          s.event_time > t.event_time OR (s.event_time = t.event_time AND NOT (
            t.customer_id <=> s.customer_id AND t.store_id <=> s.store_id
            AND t.channel <=> s.channel AND t.order_total <=> s.order_total
            AND t.discount_amount <=> s.discount_amount AND t.tax_amount <=> s.tax_amount
            AND t.net_revenue <=> s.net_revenue AND t.order_status <=> s.order_status
            AND t.source <=> s.source
          ))
        ) THEN UPDATE SET
          t.customer_id = s.customer_id, t.store_id = s.store_id, t.event_time = s.event_time,
          t.channel = s.channel, t.order_total = s.order_total, t.discount_amount = s.discount_amount,
          t.tax_amount = s.tax_amount, t.net_revenue = s.net_revenue, t.order_status = s.order_status,
          t.source = s.source, t._microbatch_id = s._microbatch_id, t._processed_at = s._processed_at
        WHEN NOT MATCHED THEN INSERT
          (order_id, customer_id, store_id, event_time, channel, order_total, discount_amount,
           tax_amount, net_revenue, order_status, source, _microbatch_id, _processed_at)
        VALUES (s.order_id, s.customer_id, s.store_id, s.event_time, s.channel, s.order_total,
                s.discount_amount, s.tax_amount, s.net_revenue, s.order_status, s.source,
                s._microbatch_id, s._processed_at)
        """).first()
        counters["silver"] = int(silver_result["num_affected_rows"])
        # Bronze retains historic event keys, including an order's previous
        # minute/channel, so replay after a partial merge repairs both groups.
        session.sql(f"""
        CREATE OR REPLACE TEMP VIEW _rt_gold_batch AS
        WITH keys AS (
            SELECT DISTINCT date_trunc('minute', b.event_time) AS event_minute, b.channel
            FROM {CAT}.retail_bronze.realtime_order_events b
            LEFT SEMI JOIN _rt_silver_batch s ON b.order_id = s.order_id
        )
        SELECT k.event_minute, k.channel,
               {AVAILABLE_MINUTE_FIELDS},
               current_timestamp() AS last_updated
        FROM keys k LEFT JOIN {CAT}.retail_silver.fact_orders_realtime f
          ON date_trunc('minute', f.event_time) = k.event_minute AND f.channel = k.channel
        GROUP BY k.event_minute, k.channel
        """)
        session.sql(f"""
        MERGE INTO {CAT}.retail_gold.live_sales_minute t USING _rt_gold_batch s
        ON t.event_minute = s.event_minute AND t.channel = s.channel
        WHEN MATCHED AND s.order_count = 0 THEN DELETE
        WHEN MATCHED AND NOT (
            t.order_count <=> s.order_count AND t.unique_customers <=> s.unique_customers
            AND t.gross_sales <=> s.gross_sales AND t.discounts <=> s.discounts
            AND t.revenue <=> s.revenue AND t.avg_order_value <=> s.avg_order_value
        ) THEN UPDATE SET t.order_count = s.order_count, t.unique_customers = s.unique_customers,
          t.gross_sales = s.gross_sales, t.discounts = s.discounts, t.revenue = s.revenue,
          t.avg_order_value = s.avg_order_value, t.last_updated = s.last_updated
        WHEN NOT MATCHED AND s.order_count > 0 THEN INSERT
          (event_minute, channel, order_count, unique_customers, gross_sales, discounts,
           revenue, avg_order_value, last_updated)
        VALUES (s.event_minute, s.channel, s.order_count, s.unique_customers, s.gross_sales,
                s.discounts, s.revenue, s.avg_order_value, s.last_updated)
        """)
        finished_at = datetime.now(timezone.utc)
        # A numeric epoch avoids client-local TimestampType collection semantics.
        lag = max(0.0, finished_at.timestamp() - stats["latest_event_epoch_us"] / 1_000_000)
        write_metrics(session, batch_id, counters, started_at, started, lag, "SUCCEEDED", "")
    except Exception as exc:
        try:
            write_metrics(session, batch_id, counters, started_at, started, None,
                          "FAILED", type(exc).__name__)
        except Exception as metrics_error:
            print(f"Unable to record microbatch failure: {type(metrics_error).__name__}")
        raise

# COMMAND ----------

def start_stream_receipt():
    if not WORKFLOW_RUN_ID:
        print(f"Interactive AvailableNow invocation={RUN_ID} checkpoint_generation={CHECKPOINT_ID}")
    spark.sql(f"""
        INSERT INTO {executions_table} (workflow_run_id, invocation_id, checkpoint_id, status, started_at)
        VALUES (:workflow, :invocation, :checkpoint, 'RUNNING', current_timestamp())
    """, args=execution_identity).collect()


def run_available_now():
    query = (stream_events.writeStream.queryName(STREAM_NAME).foreachBatch(process_microbatch)
             .option("checkpointLocation", CHECKPOINT).trigger(availableNow=True).start())
    query.awaitTermination()


def collect_committed_stream_rows():
    from retail_stream_recovery import COMMITTED_ROWS_SQL
    # foreachBatch runs in a separate serverless process. Count only an
    # unambiguous set of persisted metrics, just as for operator recovery.
    rows = spark.sql(f"""SELECT {COMMITTED_ROWS_SQL} AS n
        FROM {CAT}.retail_monitoring.streaming_metrics WHERE invocation_id=:invocation""",
        args={"generation": CHECKPOINT_ID, "invocation": RUN_ID}).first().n
    if rows is None:
        raise RuntimeError("Invalid or conflicting AvailableNow microbatch receipts")
    return rows


def write_stream_summary(status, rows):
    finished = datetime.now(timezone.utc)
    duration = round((finished - _stream_start).total_seconds(), 2)
    spark.sql(f"""
        MERGE INTO {CAT}.retail_monitoring.pipeline_runs AS target
        USING (
            SELECT :invocation AS run_id, :status AS status, CAST(:rows AS BIGINT) AS rows_written,
                   :started AS start_time, :finished AS end_time, :duration AS duration_seconds,
                   :project AS project_version, :message AS error_message
        ) AS source ON target.run_id = source.run_id AND target.notebook = '06_realtime_streaming'
        WHEN MATCHED THEN UPDATE SET status=source.status, rows_written=source.rows_written,
            end_time=source.end_time, duration_seconds=source.duration_seconds, error_message=source.error_message
        WHEN NOT MATCHED THEN INSERT
            (run_id, notebook, layer, status, rows_written, start_time, end_time, duration_seconds,
             project_version, environment, error_message)
        VALUES (source.run_id, '06_realtime_streaming', 'realtime', source.status, source.rows_written,
                source.start_time, source.end_time, source.duration_seconds, source.project_version,
                'free-edition', source.error_message)
        """, args={"invocation": RUN_ID, "status": status, "rows": rows, "started": _stream_start,
                    "finished": finished, "duration": duration, "project": PROJECT_VERSION,
                    "message": "Stream attempt did not finalize" if status == "FAILED" else ""}).collect()


def finish_stream_receipt(status, rows=None):
    spark.sql(f"""
        UPDATE {executions_table} SET status = :status, rows_written = :rows,
            finished_at = current_timestamp()
        WHERE workflow_run_id = :workflow AND invocation_id = :invocation AND checkpoint_id = :checkpoint
          AND status = 'RUNNING'
        """, args={**execution_identity, "status": status, "rows": rows}).collect()
    results = spark.sql(f"""
        SELECT status, rows_written FROM {executions_table}
        WHERE workflow_run_id = :workflow AND invocation_id = :invocation AND checkpoint_id = :checkpoint
        LIMIT 2
        """, args=execution_identity).collect()
    if len(results) != 1:
        raise RuntimeError("Expected one stream execution receipt.")
    return results[0]


def mark_stream_succeeded(rows):
    receipt = finish_stream_receipt("SUCCEEDED", rows)
    if receipt.status != "SUCCEEDED" or receipt.rows_written != rows:
        raise RuntimeError("Stream execution did not confirm committed rows.")


def mark_stream_failed():
    return finish_stream_receipt("FAILED")


def run_and_finalize():
    rows = 0
    finalizing = False
    try:
        # Target setup, landing and source construction already completed.
        # Include the insert in the guard in case its acknowledgement is lost.
        start_stream_receipt()
        run_available_now()
        rows = collect_committed_stream_rows()
        write_stream_summary("SUCCEEDED", rows)
        finalizing = True
        mark_stream_succeeded(rows)
    except Exception:
        try:
            # An acknowledged SQL exception may arrive after the Delta write.
            # The conditional update never overwrites a terminal success.
            actual = mark_stream_failed()
            # A terminal success can only reconcile this summary when its
            # row count also matches the persisted microbatch evidence.
            if finalizing and actual.status == "SUCCEEDED" and actual.rows_written == rows:
                return
            write_stream_summary("FAILED", rows)
        except Exception as audit_error:
            print(f"Unable to reconcile stream failure ({type(audit_error).__name__}).")
        raise


run_and_finalize()
print("AvailableNow streaming and monitoring completed.")
print("Re-run this notebook later to land and process the next incremental event batch.")

# COMMAND ----------

# DBTITLE 1,Streaming Display
try:
    display(spark.sql(f"""SELECT event_minute, channel, order_count, unique_customers, revenue, avg_order_value, last_updated
        FROM {CAT}.retail_gold.live_sales_minute ORDER BY event_minute DESC, revenue DESC LIMIT 30"""))
    display(spark.sql(f"""SELECT stream_name, microbatch_id, input_rows, processing_ms, event_lag_seconds, status, batch_finished_at
        FROM {CAT}.retail_monitoring.streaming_metrics WHERE stream_name='{STREAM_NAME}' ORDER BY microbatch_id DESC LIMIT 20"""))
except Exception as error:
    print(f"Streaming preview unavailable ({type(error).__name__}).")
