# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 06B · Lakeflow Managed Realtime Pipeline Source
# MAGIC **Do not run this notebook as a normal notebook.** It is source code for a Lakeflow pipeline and imports `pyspark.pipelines`, which is available only in pipeline context.
# MAGIC 
# MAGIC The companion DAB deploys it as a **serverless** pipeline. Bronze and Silver retain the event history. Materialized views validate immutable event IDs, select the latest state per order using `(event_time, event_id)`, and aggregate non-cancelled orders. Exact replays do not add orders; late events cannot replace newer states; channel/minute corrections remove stale contributions. Start an update on demand in Jobs & Pipelines. The scheduled job runs the separate AvailableNow implementation. These views may recompute retained history; this is not a bounded-state streaming claim.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F, types as T

CAT = spark.conf.get("retail.source_catalog", "workspace")
INPUT_PATH = f"/Volumes/{CAT}/retail_monitoring/retail_ai_files/incoming_orders"

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), False),
    T.StructField("order_id", T.StringType(), False),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("store_id", T.StringType(), True),
    T.StructField("event_time", T.TimestampType(), False),
    T.StructField("channel", T.StringType(), False),
    T.StructField("order_total", T.DoubleType(), False),
    T.StructField("discount_amount", T.DoubleType(), False),
    T.StructField("tax_amount", T.DoubleType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("source", T.StringType(), False),
])

# COMMAND ----------

@dp.table(
    name="orders_bronze_stream",
    comment="Free Edition demo order events incrementally ingested from a Unity Catalog Volume",
)
@dp.expect_or_drop("valid_event_id", "event_id IS NOT NULL AND length(trim(event_id)) > 0")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND length(trim(order_id)) > 0")
@dp.expect_or_drop("valid_event_time", "event_time IS NOT NULL")
@dp.expect_or_drop("valid_channel", "channel IN ('web','mobile','store')")
@dp.expect_or_drop("valid_amount", "order_total > 0 AND order_total < double('Infinity') AND discount_amount BETWEEN 0 AND order_total")
@dp.expect_or_drop("valid_tax", "tax_amount >= 0 AND tax_amount < double('Infinity')")
@dp.expect_or_drop("valid_status_source", "length(trim(status)) > 0 AND length(trim(source)) > 0")
def orders_bronze_stream():
    return (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(EVENT_SCHEMA)
            .load(INPUT_PATH)
            .withColumn("_pipeline_ingested_at", F.current_timestamp()))

# COMMAND ----------

@dp.table(
    name="orders_silver_stream",
    comment="Typed, quality-filtered realtime order facts",
)
@dp.expect_or_drop("positive_net_revenue", "net_revenue >= 0")
def orders_silver_stream():
    return (spark.readStream.table("orders_bronze_stream")
            .select(
                "event_id","order_id","customer_id","store_id","event_time","channel",
                "order_total","discount_amount","tax_amount",
                F.when(F.lower(F.trim(F.col("status"))).isin("cancelled", "canceled"), F.lit(0.0))
                 .otherwise(F.round(F.col("order_total")-F.col("discount_amount"),2)).alias("net_revenue"),
                F.col("status").alias("order_status"),"source","_pipeline_ingested_at"
            ))

# COMMAND ----------

@dp.materialized_view(
    name="orders_event_identity_pipeline",
    comment="Immutable event identity guard; a conflicting event ID fails the managed update",
)
@dp.expect_or_fail("immutable_event_payload", "payload_count = 1")
def orders_event_identity_pipeline():
    # Ignore ingestion timestamps: a byte-equivalent event can be landed again.
    # named_struct retains null-valued fields when checking payload identity.
    return spark.sql("""
        SELECT event_id, COUNT(DISTINCT to_json(named_struct(
          'order_id',order_id,'customer_id',customer_id,'store_id',store_id,
          'event_time',event_time,'channel',channel,'order_total',order_total,
          'discount_amount',discount_amount,'tax_amount',tax_amount,
          'order_status',order_status,'source',source))) AS payload_count
        FROM orders_silver_stream GROUP BY event_id
    """)


@dp.materialized_view(
    name="orders_current_pipeline",
    comment="One canonical current state per order; timestamp then event ID wins ties",
)
def orders_current_pipeline():
    return spark.sql("""
        WITH ranked AS (
          SELECT s.*, ROW_NUMBER() OVER (
            PARTITION BY s.order_id
            ORDER BY s.event_time DESC,s.event_id DESC,s._pipeline_ingested_at DESC
          ) AS state_rank
          FROM orders_silver_stream s JOIN orders_event_identity_pipeline i
          ON s.event_id=i.event_id WHERE i.payload_count=1
        )
        SELECT event_id,order_id,customer_id,store_id,event_time,channel,
          order_total,discount_amount,tax_amount,
          CASE WHEN lower(trim(order_status)) IN ('cancelled','canceled') THEN 0.0
            ELSE ROUND(order_total-discount_amount,2) END AS net_revenue,order_status,source,
          _pipeline_ingested_at
        FROM ranked WHERE state_rank=1
    """)


@dp.materialized_view(
    name="live_sales_minute_pipeline",
    comment="Minute/channel KPIs from current non-cancelled order states",
)
def live_sales_minute_pipeline():
    return spark.sql("""
        SELECT date_trunc('minute',event_time) AS event_minute,channel,
          COUNT(order_id) AS order_count,COUNT(DISTINCT customer_id) AS unique_customers,
          ROUND(SUM(order_total),2) AS gross_sales,ROUND(SUM(discount_amount),2) AS discounts,
          ROUND(SUM(net_revenue),2) AS revenue,ROUND(AVG(net_revenue),2) AS avg_order_value,
          MAX(_pipeline_ingested_at) AS last_updated
        FROM orders_current_pipeline
        WHERE lower(trim(order_status)) NOT IN ('cancelled','canceled')
        GROUP BY date_trunc('minute',event_time),channel
    """)
