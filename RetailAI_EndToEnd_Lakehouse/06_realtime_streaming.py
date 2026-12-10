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

spark.conf.set("spark.sql.session.timeZone", "UTC")
_stream_start = datetime.now(timezone.utc).replace(tzinfo=None)
STREAM_NAME = "retail_orders_available_now"
FILE_VOLUME = "retail_ai_files"
VOLUME_ROOT = f"/Volumes/{CAT}/retail_monitoring/{FILE_VOLUME}"
INPUT_PATH = f"{VOLUME_ROOT}/incoming_orders"
CHECKPOINT = f"{VOLUME_ROOT}/checkpoints/orders_available_now_v4"
dbutils.widgets.text("events_per_run", "500", "New events this run")
EVENTS_PER_RUN = max(10, min(5000, int(dbutils.widgets.get("events_per_run"))))
try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.retail_monitoring.{FILE_VOLUME} COMMENT 'Retail AI Free Edition landing files and streaming checkpoints'")
except Exception as e:
    raise RuntimeError(f"A writable Unity Catalog volume is required. Run 00_setup or create {CAT}.retail_monitoring.{FILE_VOLUME}. Details: {str(e)[:240]}")
dbutils.widgets.text("event_batch_id", "", "Landing batch ID")
dbutils.widgets.dropdown("recover_missing_dates", "false", ["false", "true"], "Recover missing scheduled dates")
RUN_ID = uuid.uuid4().hex
RUN_TOKEN = dbutils.widgets.get("event_batch_id").strip() or RUN_ID
if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", RUN_TOKEN):
    raise ValueError("Landing batch ID may contain letters, digits, hyphens, and underscores.")
print(f"Catalog={CAT} | mode=AvailableNow | events_this_run={EVENTS_PER_RUN}")
print(f"Input={INPUT_PATH}")
print(f"Checkpoint={CHECKPOINT}")

# COMMAND ----------

# DBTITLE 1,Streaming Target Tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.retail_bronze.realtime_order_events (
  event_id STRING, order_id STRING, customer_id STRING, store_id STRING,
  event_time TIMESTAMP, channel STRING, order_total DOUBLE, discount_amount DOUBLE,
  tax_amount DOUBLE, status STRING, source STRING, _microbatch_id LONG, _ingestion_ts TIMESTAMP
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
""")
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
existing_files = {file.name for file in dbutils.fs.ls(INPUT_PATH)}
landing_tokens = [RUN_TOKEN]
recover = dbutils.widgets.get("recover_missing_dates") == "true"
if recover:
    through = date.fromisoformat(RUN_TOKEN)
    published = spark.sql(f"""
    SELECT business_date FROM {CAT}.retail_monitoring.ingestion_manifest
    WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
    ORDER BY business_date
    """, args={"through": through}).collect()
    landing_tokens = [row.business_date.isoformat() for row in published
                      if f"orders_{row.business_date.isoformat()}.json" not in existing_files][:7]
    print(f"Scheduled landing recovery through {through}: {landing_tokens}")

def land_events(batch_token):
    landing_file = f"orders_{batch_token}.json"
    if landing_file in existing_files:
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
])
stream_events = (spark.readStream.schema(EVENT_SCHEMA)
                 .option("maxFilesPerTrigger", 100)
                 .option("maxFileAge", "3650d")
                 .json(INPUT_PATH))
print("Structured Streaming file source defined with an explicit schema.")

# COMMAND ----------

# DBTITLE 1,Microbatch Processor (Optimized)
def write_metrics(session, batch_id, input_rows, bronze_rows, silver_rows, started_at, started, lag, status, message):
    millisecond_duration = int((time.perf_counter() - started) * 1000)
    values = {"stream": STREAM_NAME, "batch": int(batch_id), "rows": input_rows,
              "bronze": bronze_rows, "silver": silver_rows, "started": started_at, "duration": millisecond_duration,
              "lag": lag, "status": status, "message": message}
    session.sql(f"""
    MERGE INTO {CAT}.retail_monitoring.streaming_metrics t
    USING (SELECT :stream AS stream_name, :batch AS microbatch_id, :rows AS input_rows,
                  :bronze AS bronze_rows, :silver AS silver_rows, :started AS batch_started_at,
                  current_timestamp() AS batch_finished_at, :duration AS processing_ms,
                  CAST(:lag AS DOUBLE) AS event_lag_seconds, :status AS status,
                  :message AS error_message) s
    ON t.stream_name = s.stream_name AND t.microbatch_id = s.microbatch_id
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """, args=values)


def process_microbatch(batch_df, batch_id):
    session = batch_df.sparkSession
    started = time.perf_counter()
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    input_rows = bronze_rows = silver_rows = 0
    try:
        staged = (batch_df.filter(
            "length(event_id) > 0 AND length(order_id) > 0 AND event_time IS NOT NULL "
            "AND channel IN ('web', 'mobile', 'store') AND order_total > 0 "
            "AND discount_amount BETWEEN 0 AND order_total"
        ).dropDuplicates(["event_id"])
         .withColumn("_microbatch_id", F.lit(int(batch_id)))
         .withColumn("_ingestion_ts", F.current_timestamp()))
        stats = staged.agg(F.count("*").alias("n"), F.countDistinct("order_id").alias("orders"),
                           F.max("event_time").alias("latest_event")).first()
        input_rows = stats.n
        if input_rows == 0:
            return
        staged.createOrReplaceTempView("_rt_bronze_batch")
        merge_result = session.sql(f"""
        MERGE INTO {CAT}.retail_bronze.realtime_order_events t
        USING _rt_bronze_batch s ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """).first()
        bronze_rows = int(merge_result["num_inserted_rows"])
        (staged.withColumn("candidate", F.row_number().over(
            Window.partitionBy("order_id").orderBy(F.desc("event_time"), F.desc("event_id"))
        )).where("candidate = 1").select(
            "order_id", "customer_id", "store_id", "event_time", "channel",
            "order_total", "discount_amount", "tax_amount",
            F.round(F.col("order_total") - F.col("discount_amount"), 2).alias("net_revenue"),
            F.col("status").alias("order_status"), "source", "_microbatch_id",
            F.current_timestamp().alias("_processed_at")
        ).createOrReplaceTempView("_rt_silver_batch"))
        session.sql(f"""
        MERGE INTO {CAT}.retail_silver.fact_orders_realtime t
        USING _rt_silver_batch s ON t.order_id = s.order_id
        WHEN MATCHED AND s.event_time > t.event_time THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)
        silver_rows = stats.orders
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
               COUNT(f.order_id) AS order_count, COUNT(DISTINCT f.customer_id) AS unique_customers,
               ROUND(SUM(f.order_total), 2) AS gross_sales, ROUND(SUM(f.discount_amount), 2) AS discounts,
               ROUND(SUM(f.net_revenue), 2) AS revenue, ROUND(AVG(f.net_revenue), 2) AS avg_order_value,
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
        ) THEN UPDATE SET *
        WHEN NOT MATCHED AND s.order_count > 0 THEN INSERT *
        """)
        finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
        lag = max(0.0, (finished_at - stats.latest_event.replace(tzinfo=None)).total_seconds())
        write_metrics(session, batch_id, input_rows, bronze_rows, silver_rows, started_at, started, lag, "SUCCEEDED", "")
    except Exception as exc:
        try:
            write_metrics(session, batch_id, input_rows, bronze_rows, silver_rows, started_at, started, None,
                          "FAILED", type(exc).__name__)
        except Exception as metrics_error:
            print(f"Unable to record microbatch failure: {type(metrics_error).__name__}")
        raise

# COMMAND ----------

query = (stream_events.writeStream.queryName(STREAM_NAME).foreachBatch(process_microbatch).option("checkpointLocation", CHECKPOINT).trigger(availableNow=True).start())
query.awaitTermination()
print(f"✅ AvailableNow streaming run completed successfully: {query.name}")
print("Re-run this notebook later to land and process the next incremental event batch.")

# COMMAND ----------

# DBTITLE 1,Streaming Display & Monitoring
display(spark.sql(f"""SELECT event_minute, channel, order_count, unique_customers, revenue, avg_order_value, last_updated FROM {CAT}.retail_gold.live_sales_minute ORDER BY event_minute DESC, revenue DESC LIMIT 30"""))
display(spark.sql(f"""SELECT stream_name, microbatch_id, input_rows, processing_ms, event_lag_seconds, status, batch_finished_at FROM {CAT}.retail_monitoring.streaming_metrics WHERE stream_name='{STREAM_NAME}' ORDER BY microbatch_id DESC LIMIT 20"""))
print("Free Edition streaming pattern: finite landing batch + Trigger.AvailableNow() + persistent checkpoint.")
# foreachBatch runs in a separate serverless process, so read persisted metrics.
# The persistent checkpoint excludes concurrent writers to this stream.
_stream_end = datetime.now(timezone.utc).replace(tzinfo=None)
rows_written = int(spark.sql(f"""SELECT COALESCE(SUM(bronze_rows),0) AS n
 FROM {CAT}.retail_monitoring.streaming_metrics
 WHERE stream_name=:stream AND status='SUCCEEDED' AND batch_started_at>=:started""",
 args={"stream": STREAM_NAME, "started": _stream_start}).first().n)
_stream_duration = round((_stream_end - _stream_start).total_seconds(), 2)
_run_df = spark.createDataFrame([(RUN_ID,'06_realtime_streaming','realtime','SUCCEEDED',rows_written,_stream_start,_stream_end,_stream_duration,PROJECT_VERSION,'free-edition','')],['run_id','notebook','layer','status','rows_written','start_time','end_time','duration_seconds','project_version','environment','error_message'])
_run_df.write.format('delta').mode('append').saveAsTable(f"{CAT}.retail_monitoring.pipeline_runs")
print(f"Pipeline monitoring row recorded | Bronze rows={rows_written} | duration={_stream_duration}s")
