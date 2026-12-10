# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC ## 02 - Silver & Gold · Curated Analytics Layer
# MAGIC Transforms Bronze into typed Silver facts/dimensions and business-facing Gold products. Revenue is refund-aware, cancelled orders recognize zero revenue, product KPIs aggregate sales/reviews/refunds independently to avoid many-to-many inflation, and dates are explicitly typed.
# MAGIC 
# MAGIC The batch Gold layer is complemented by `06_realtime_streaming`, which maintains separate live minute-level KPIs without rebuilding historical tables.

# COMMAND ----------

# DBTITLE 1,Silver/Gold Setup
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
from retail_demo_scenarios import EXPANDED_V1_COUNTS
from retail_publication import begin_publication, read_publication

spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_ID = str(uuid.uuid4())[:8]
_silver_start = datetime.now(timezone.utc).replace(tzinfo=None)
NOW = _silver_start
MANIFEST = f"{CAT}.retail_monitoring.ingestion_manifest"
PUBLICATION = f"{CAT}.retail_monitoring.curation_publication"
CURATION_VERSION = "retail-curation-v2"
publication = read_publication(spark, PUBLICATION)
revision_refresh = publication is None or publication.published_version != CURATION_VERSION
# Fail before opening a publication rather than partially committing a large backlog.
MAX_CURATION_BATCHES = 1000
batches = spark.sql(f"""
SELECT batch_id, expected_rows FROM {MANIFEST} WHERE status IN ('BRONZE_WRITTEN', 'TRANSFORMED')
ORDER BY batch_id LIMIT {MAX_CURATION_BATCHES + 1}
""").collect()
if len(batches) > MAX_CURATION_BATCHES:
    raise RuntimeError("Curation backlog exceeds the reviewed batch budget")
batch_ids = [row.batch_id for row in batches]
begin_publication(spark, PUBLICATION, RUN_ID, CURATION_VERSION, batch_ids, publication)
full_snapshot = "snapshot_v1" in batch_ids or revision_refresh
has_expanded_batch = any(batch_id.startswith("expanded_v1_") for batch_id in batch_ids)
has_daily_batch = has_expanded_batch or any(batch_id.startswith("daily_") for batch_id in batch_ids)
expanded_dimensions_and_returns = {"dim_customers", "dim_products", "fact_returns"}
batch_sql = ", ".join(f"'{batch_id}'" for batch_id in batch_ids) or "NULL"
incremental_silver = {
    "fact_orders": f"o._batch_id IN ({batch_sql})",
    "fact_order_items": f"_batch_id IN ({batch_sql})",
    "fact_payments": f"_batch_id IN ({batch_sql})",
    "dim_customers": f"_batch_id IN ({batch_sql})",
    "dim_products": f"p._batch_id IN ({batch_sql})",
    "fact_returns": f"r._batch_id IN ({batch_sql})",
}
incremental_gold = {
    "daily_sales_summary": "EXISTS (SELECT 1 FROM _changed_orders c WHERE c.order_date = f.order_date AND c.channel = f.channel)",
    "customer_kpis": "EXISTS (SELECT 1 FROM _changed_orders k WHERE k.customer_id = c.customer_id)",
    "product_kpis": "EXISTS (SELECT 1 FROM _changed_products k WHERE k.product_id = p.product_id)",
    "store_performance": "EXISTS (SELECT 1 FROM _changed_orders k WHERE k.store_id = s.store_id)",
}
date_sensitive = {"dim_date", "customer_lifetime_value", "customer_360", "executive_kpi"}

def publish(table, key, source):
    full_name = f"{CAT}.{table}"
    name = table.split(".")[1]
    exists = spark.catalog.tableExists(full_name)
    if not exists:
        spark.sql(f"CREATE TABLE {full_name} USING DELTA AS {source}")
        return
    if not full_snapshot and name not in date_sensitive:
        if name in expanded_dimensions_and_returns and not has_expanded_batch:
            return
        if not has_daily_batch or name not in incremental_silver.keys() | incremental_gold.keys():
            return
    columns = spark.table(full_name).columns
    source_columns = spark.sql(source).columns
    if sorted(source_columns) != sorted(columns):
        raise RuntimeError(f"Reviewed curation schema differs for {full_name}: {source_columns}")
    assignments = ", ".join(f"t.`{column}` = s.`{column}`" for column in columns)
    target_list = ", ".join(f"`{column}`" for column in columns)
    source_list = ", ".join(f"s.`{column}`" for column in columns)
    join = " AND ".join(f"t.{col} <=> s.{col}" for col in key.split()) or "true"
    changed = " OR ".join(f"NOT (t.{col} <=> s.{col})" for col in columns)
    stale_rows = "WHEN NOT MATCHED BY SOURCE THEN DELETE" if full_snapshot else ""
    spark.sql(f"""
    MERGE INTO {full_name} t USING ({source}) s ON {join}
    WHEN MATCHED AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({target_list}) VALUES ({source_list})
    {stale_rows}
    """)

def affected(name):
    if full_snapshot or not spark.catalog.tableExists(f"{CAT}.{name}"):
        return "true"
    short_name = name.split(".")[1]
    return (incremental_silver | incremental_gold).get(short_name, "true")

print(f"Run: {RUN_ID} | Bronze batches: {batch_ids}")

# COMMAND ----------

# DBTITLE 1,Capture affected keys before updating Silver
AFFECTED_KEYS = f"{CAT}.retail_monitoring.curation_order_keys"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AFFECTED_KEYS} (
    batch_id STRING, order_id STRING, customer_id STRING, store_id STRING,
    order_date DATE, channel STRING, product_id STRING
) USING DELTA
""")
if has_daily_batch:
    orders = f"{CAT}.retail_bronze.orders"
    bronze_items = f"{CAT}.retail_bronze.order_items"
    order_fact = f"{CAT}.retail_silver.fact_orders"
    item_fact = f"{CAT}.retail_silver.fact_order_items"
    previous = ""
    if spark.catalog.tableExists(order_fact) and spark.catalog.tableExists(item_fact):
        previous = f"""
        UNION
        SELECT b._batch_id, s.order_id, s.customer_id, s.store_id,
               s.order_date, s.channel, i.product_id
        FROM {orders} b JOIN {order_fact} s ON s.order_id = b.order_id
        LEFT JOIN {item_fact} i ON i.order_id = s.order_id
        WHERE b._batch_id IN ({batch_sql})
        """
    spark.sql(f"""
    MERGE INTO {AFFECTED_KEYS} t USING (
        SELECT DISTINCT b._batch_id AS batch_id, b.order_id, b.customer_id, b.store_id,
               TO_DATE(b.order_date) AS order_date, b.channel, i.product_id
        FROM {orders} b LEFT JOIN {bronze_items} i ON i.order_id = b.order_id
        WHERE b._batch_id IN ({batch_sql})
        {previous}
    ) s ON t.batch_id = s.batch_id AND t.order_id = s.order_id
        AND t.customer_id <=> s.customer_id AND t.store_id <=> s.store_id
        AND t.order_date <=> s.order_date AND t.channel <=> s.channel AND t.product_id <=> s.product_id
    WHEN NOT MATCHED THEN INSERT (batch_id, order_id, customer_id, store_id, order_date, channel, product_id)
    VALUES (s.batch_id, s.order_id, s.customer_id, s.store_id, s.order_date, s.channel, s.product_id)
    """)

# COMMAND ----------

publish("retail_silver.dim_date", "date_key", f"""
SELECT cast(date_format(d,'yyyyMMdd') as int) as date_key, d as full_date,
       year(d) as year, quarter(d) as quarter, month(d) as month,
       date_format(d,'MMMM') as month_name, weekofyear(d) as week_of_year,
       dayofmonth(d) as day_of_month, dayofweek(d) as day_of_week,
       date_format(d,'EEEE') as day_name,
       CASE WHEN dayofweek(d) IN (1,7) THEN true ELSE false END as is_weekend,
       CASE WHEN month(d) IN (12,1,2) THEN 'Winter' WHEN month(d) IN (3,4,5) THEN 'Spring'
            WHEN month(d) IN (6,7,8) THEN 'Summer' ELSE 'Autumn' END as season
FROM (SELECT explode(sequence(add_months(current_date(),-120), date_add(current_date(),730), interval 1 day)) as d)
""")
print("Created: dim_date")

# COMMAND ----------

publish("retail_silver.dim_customers", "customer_id", f"""
SELECT customer_id, first_name, last_name, concat(first_name,' ',last_name) as full_name,
       lower(trim(email)) as email_normalized, phone, to_date(date_of_birth) as date_of_birth,
       customer_segment, to_date(registration_date) as registration_date, country, city, status,
       loyalty_points, current_date() as valid_from, date('9999-12-31') as valid_to,
       true as is_current, _batch_id, _run_id
FROM {CAT}.retail_bronze.customers
WHERE {affected('retail_silver.dim_customers')}
""")
print("Created: dim_customers")

# COMMAND ----------

publish("retail_silver.dim_products", "product_id", f"SELECT p.product_id, p.name as product_name, p.category_id, c.name as category_name, p.supplier_id, p.price, p.cost, p.price-p.cost as gross_margin, round((p.price-p.cost)/p.price*100,2) as margin_pct, p.sku, p.weight_kg, p.status FROM {CAT}.retail_bronze.products p LEFT JOIN {CAT}.retail_bronze.categories c ON p.category_id=c.category_id WHERE {affected('retail_silver.dim_products')}")
print("Created: dim_products")

# COMMAND ----------

publish("retail_silver.dim_stores", "store_id", f"""
SELECT store_id, name as store_name, city, state, country, store_type, size_sqft,
       to_date(opened_date) as opened_date, status
FROM {CAT}.retail_bronze.stores
""")
publish("retail_silver.dim_suppliers", "supplier_id", f"""
SELECT supplier_id, name as supplier_name, country, contact_email, rating, lead_time_days, status,
       CASE WHEN rating>=4.5 THEN 'Tier1' WHEN rating>=3.5 THEN 'Tier2' ELSE 'Tier3' END as tier
FROM {CAT}.retail_bronze.suppliers
""")
print("Created: dim_stores, dim_suppliers")

# COMMAND ----------

publish("retail_silver.fact_orders", "order_id", f"""
WITH approved_refunds AS (
  SELECT order_id, SUM(CASE WHEN status='Approved' THEN refund_amount ELSE 0 END) AS approved_refund_amount
  FROM {CAT}.retail_bronze.returns returns
  WHERE EXISTS (SELECT 1 FROM {CAT}.retail_bronze.orders o WHERE o.order_id = returns.order_id AND {affected('retail_silver.fact_orders')})
  GROUP BY order_id
)
SELECT o.order_id, o.customer_id, o.store_id,
       cast(date_format(to_date(o.order_date),'yyyyMMdd') as int) as order_date_key,
       to_date(o.order_date) as order_date, o.status as order_status, o.channel,
       cast(o.order_total as double) as order_total,
       cast(o.discount_amount as double) as discount_amount,
       cast(o.tax_amount as double) as tax_amount,
       round(o.order_total-o.discount_amount,2) AS net_sales_before_refunds,
       round(COALESCE(r.approved_refund_amount,0),2) AS approved_refund_amount,
       CASE WHEN o.status='Cancelled' THEN 0.0
            ELSE round(GREATEST(o.order_total-o.discount_amount-COALESCE(r.approved_refund_amount,0),0.0),2) END as net_revenue,
       o.currency, o._batch_id, o._run_id
FROM {CAT}.retail_bronze.orders o
LEFT JOIN approved_refunds r ON o.order_id=r.order_id
WHERE o.customer_id IS NOT NULL AND o.order_total>0 AND {affected('retail_silver.fact_orders')}
""")
print("Created: fact_orders")

# COMMAND ----------

publish("retail_silver.fact_order_items", "item_id", f"SELECT item_id, order_id, product_id, quantity, unit_price, line_total, discount_pct, round(line_total*(1-discount_pct),2) as net_line_total FROM {CAT}.retail_bronze.order_items WHERE quantity>0 AND unit_price>0 AND {affected('retail_silver.fact_order_items')}")
print("Created: fact_order_items")

# COMMAND ----------

publish("retail_silver.fact_payments", "payment_id", f"""
SELECT payment_id, order_id, amount, method, status as payment_status,
       to_date(payment_date) as payment_date, currency, transaction_ref
FROM {CAT}.retail_bronze.payments WHERE amount>0 AND {affected('retail_silver.fact_payments')}
""")
publish("retail_silver.fact_shipments", "shipment_id", f"""
SELECT shipment_id, order_id, carrier, tracking_number, status as shipment_status,
       to_date(ship_date) as ship_date, to_date(estimated_delivery) as estimated_delivery,
       to_date(actual_delivery) as actual_delivery, weight_kg,
       CASE WHEN actual_delivery IS NULL THEN CAST(NULL AS BOOLEAN)
            WHEN to_date(actual_delivery)<=to_date(estimated_delivery) THEN true ELSE false END as delivered_on_time
FROM {CAT}.retail_bronze.shipments
""")
print("Created: fact_payments, fact_shipments")

# COMMAND ----------

# DBTITLE 1,Silver Facts: Returns & Inventory
publish("retail_silver.fact_returns", "return_id", f"""
SELECT r.return_id, r.order_id, r.product_id, r.reason, to_date(r.return_date) as return_date,
       r.refund_amount, r.status as return_status,
       datediff(to_date(r.return_date),to_date(o.order_date)) as days_to_return
FROM {CAT}.retail_bronze.returns r
LEFT JOIN {CAT}.retail_bronze.orders o ON r.order_id=o.order_id
WHERE {affected('retail_silver.fact_returns')}
""")
publish("retail_silver.fact_inventory_daily_movement", "product_id warehouse_id snapshot_date", f"""
SELECT product_id, warehouse_id, to_date(event_date) as snapshot_date,
       SUM(quantity) as net_quantity,
       SUM(CASE WHEN event_type IN ('receipt','return') THEN quantity ELSE 0 END) as total_received,
       SUM(CASE WHEN event_type='sale' THEN ABS(quantity) ELSE 0 END) as total_sold,
       COUNT(*) as event_count
FROM {CAT}.retail_bronze.inventory_events
GROUP BY product_id, warehouse_id, to_date(event_date)
""")
print("Created: fact_returns, fact_inventory_daily_movement")

# COMMAND ----------

# GOLD
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _changed_orders AS
SELECT DISTINCT order_id, customer_id, store_id, order_date, channel
FROM {AFFECTED_KEYS} WHERE batch_id IN ({batch_sql})
""")
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _changed_products AS
SELECT DISTINCT product_id FROM {AFFECTED_KEYS} WHERE batch_id IN ({batch_sql}) AND product_id IS NOT NULL
""")
publish("retail_gold.daily_sales_summary", "order_date channel", f"""
SELECT order_date, channel,
       COUNT(DISTINCT order_id) AS order_attempts,
       COUNT(DISTINCT CASE WHEN order_status <> 'Cancelled' THEN order_id END) AS total_orders,
       COUNT(DISTINCT customer_id) AS unique_customers,
       ROUND(SUM(net_revenue),2) AS total_revenue,
       ROUND(AVG(CASE WHEN order_status <> 'Cancelled' THEN net_revenue END),2) AS avg_order_value,
       ROUND(SUM(CASE WHEN order_status <> 'Cancelled' THEN discount_amount ELSE 0 END),2) AS total_discounts,
       COUNT(CASE WHEN order_status='Cancelled' THEN 1 END) AS cancelled_orders
FROM {CAT}.retail_silver.fact_orders f
WHERE {affected('retail_gold.daily_sales_summary')}
GROUP BY order_date, channel
""")
if has_daily_batch:
    # A correction can move the last order out of a date/channel.
    spark.sql(f"""
    MERGE INTO {CAT}.retail_gold.daily_sales_summary t USING (
        SELECT DISTINCT k.order_date, k.channel FROM _changed_orders k
        LEFT ANTI JOIN {CAT}.retail_silver.fact_orders f
          ON f.order_date = k.order_date AND f.channel = k.channel
    ) s ON t.order_date = s.order_date AND t.channel = s.channel
    WHEN MATCHED THEN DELETE
    """)
print("Published daily sales keys.")

# COMMAND ----------

publish("retail_gold.customer_kpis", "customer_id", f"""
SELECT c.customer_id, c.full_name, c.customer_segment, c.country, c.status, c.registration_date, c.loyalty_points,
       COUNT(DISTINCT CASE WHEN o.order_status <> 'Cancelled' THEN o.order_id END) as total_orders,
       COALESCE(SUM(o.net_revenue),0) as total_revenue,
       COALESCE(AVG(CASE WHEN o.order_status <> 'Cancelled' THEN o.net_revenue END),0) as avg_order_value,
       COALESCE(MAX(CASE WHEN o.order_status <> 'Cancelled' THEN o.order_date END),c.registration_date) as last_order_date,
       datediff(current_date(), to_date(COALESCE(MAX(CASE WHEN o.order_status <> 'Cancelled' THEN o.order_date END),c.registration_date))) as days_since_last_order,
       datediff(current_date(), to_date(c.registration_date)) as tenure_days
FROM {CAT}.retail_silver.dim_customers c LEFT JOIN {CAT}.retail_silver.fact_orders o ON c.customer_id=o.customer_id
WHERE {affected('retail_gold.customer_kpis')}
GROUP BY c.customer_id,c.full_name,c.customer_segment,c.country,c.status,c.registration_date,c.loyalty_points
""")
# Age-based columns still advance for customers without a new order.
spark.sql(f"""
UPDATE {CAT}.retail_gold.customer_kpis
SET days_since_last_order = datediff(current_date(), last_order_date),
    tenure_days = datediff(current_date(), registration_date)
WHERE NOT (tenure_days <=> datediff(current_date(), registration_date))
   OR NOT (days_since_last_order <=> datediff(current_date(), last_order_date))
""")

# COMMAND ----------

publish("retail_gold.customer_lifetime_value", "customer_id", f"""
SELECT customer_id, full_name, customer_segment, total_revenue as historical_revenue, total_orders, avg_order_value, tenure_days,
       CASE WHEN tenure_days>=0 THEN round(total_revenue/GREATEST(tenure_days,30)*365*3,2) ELSE 0 END as baseline_3yr_clv,
       'historical_run_rate_floor_30d' as clv_method,
       CASE WHEN total_revenue>=5000 THEN 'Platinum' WHEN total_revenue>=2000 THEN 'Gold' WHEN total_revenue>=500 THEN 'Silver' ELSE 'Bronze' END as clv_tier
FROM {CAT}.retail_gold.customer_kpis
""")
print("Created: customer_lifetime_value")

# COMMAND ----------

publish("retail_gold.customer_360", "customer_id", f"SELECT ck.customer_id, ck.full_name, ck.customer_segment, ck.country, ck.status, ck.total_orders, ck.total_revenue, ck.avg_order_value, ck.days_since_last_order, ck.tenure_days, ck.loyalty_points, clv.baseline_3yr_clv, clv.clv_tier, CASE WHEN ck.days_since_last_order>365 THEN 'High' WHEN ck.days_since_last_order>180 THEN 'Medium' ELSE 'Low' END as recency_risk FROM {CAT}.retail_gold.customer_kpis ck LEFT JOIN {CAT}.retail_gold.customer_lifetime_value clv ON ck.customer_id=clv.customer_id")
print("Created: customer_360")

# COMMAND ----------

# Aggregate sales and reviews separately; direct joins multiply sales by review count.
publish("retail_gold.product_kpis", "product_id", f"""
WITH sales AS (
  SELECT i.product_id, COUNT(DISTINCT i.order_id) as order_count,
         SUM(i.quantity) as total_units_sold, SUM(i.net_line_total) as sales_before_refunds
  FROM {CAT}.retail_silver.fact_order_items i
  JOIN {CAT}.retail_silver.fact_orders o ON i.order_id=o.order_id
  WHERE o.order_status <> 'Cancelled'
    AND ({'true' if full_snapshot or not spark.catalog.tableExists(f'{CAT}.retail_gold.product_kpis')
         else 'EXISTS (SELECT 1 FROM _changed_products k WHERE k.product_id = i.product_id)'})
  GROUP BY i.product_id
), refunds AS (
  SELECT product_id, SUM(CASE WHEN return_status='Approved' THEN refund_amount ELSE 0 END) AS approved_refunds
  FROM {CAT}.retail_silver.fact_returns
  GROUP BY product_id
), reviews AS (
  SELECT product_id, AVG(rating) as avg_review_rating, COUNT(*) as review_count
  FROM {CAT}.retail_bronze.product_reviews GROUP BY product_id
)
SELECT p.product_id, p.product_name, p.category_name, p.price, p.margin_pct, p.status,
       COALESCE(s.order_count,0) as order_count,
       COALESCE(s.total_units_sold,0) as total_units_sold,
       ROUND(GREATEST(COALESCE(s.sales_before_refunds,0)-COALESCE(rf.approved_refunds,0),0.0),2) as total_revenue,
       ROUND(COALESCE(rf.approved_refunds,0),2) as approved_refunds,
       r.avg_review_rating, COALESCE(r.review_count,0) as review_count
FROM {CAT}.retail_silver.dim_products p
LEFT JOIN sales s ON p.product_id=s.product_id
LEFT JOIN refunds rf ON p.product_id=rf.product_id
LEFT JOIN reviews r ON p.product_id=r.product_id
WHERE {affected('retail_gold.product_kpis')}
""")
print("Created: product_kpis")

# COMMAND ----------

publish("retail_gold.store_performance", "store_id", f"""
SELECT s.store_id, s.store_name, s.city, s.state, s.store_type,
       COUNT(DISTINCT o.order_id) AS order_attempts,
       COUNT(DISTINCT CASE WHEN o.order_status <> 'Cancelled' THEN o.order_id END) AS total_orders,
       COUNT(DISTINCT CASE WHEN o.order_status <> 'Cancelled' THEN o.customer_id END) AS unique_customers,
       COALESCE(SUM(o.net_revenue),0) AS total_revenue,
       COALESCE(AVG(CASE WHEN o.order_status <> 'Cancelled' THEN o.net_revenue END),0) AS avg_order_value
FROM {CAT}.retail_silver.dim_stores s
LEFT JOIN {CAT}.retail_silver.fact_orders o ON s.store_id=o.store_id
WHERE {affected('retail_gold.store_performance')}
GROUP BY s.store_id,s.store_name,s.city,s.state,s.store_type
""")
publish("retail_gold.supplier_performance", "supplier_id", f"SELECT s.supplier_id, s.supplier_name, s.country, s.tier, s.rating, s.lead_time_days, COUNT(DISTINCT p.product_id) as product_count FROM {CAT}.retail_silver.dim_suppliers s LEFT JOIN {CAT}.retail_bronze.products p ON s.supplier_id=p.supplier_id GROUP BY s.supplier_id,s.supplier_name,s.country,s.tier,s.rating,s.lead_time_days")
print("Created: store_performance, supplier_performance")

# COMMAND ----------

publish("retail_gold.inventory_health", "product_id warehouse_id", f"SELECT i.product_id, p.product_name, p.category_name, i.warehouse_id, SUM(i.net_quantity) as current_stock, SUM(i.total_sold) as total_sold, CASE WHEN SUM(i.net_quantity)<=0 THEN 'Out of Stock' WHEN SUM(i.net_quantity)<=10 THEN 'Critical' WHEN SUM(i.net_quantity)<=50 THEN 'Low' WHEN SUM(i.net_quantity)<=200 THEN 'Normal' ELSE 'Overstocked' END as stock_status, CASE WHEN SUM(i.net_quantity)<=10 THEN true ELSE false END as reorder_flag FROM {CAT}.retail_silver.fact_inventory_daily_movement i LEFT JOIN {CAT}.retail_silver.dim_products p ON i.product_id=p.product_id GROUP BY i.product_id,p.product_name,p.category_name,i.warehouse_id")
print("Created: inventory_health")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cohorts and inventory velocity
# MAGIC Cohorts use the first observed non-cancelled purchase month and include zero-activity months through the latest observed order month. The latest observed month is partial. Inventory velocity uses up to 28 calendar days of movement history, including zero-sale days in the denominator. Days of cover is undefined when observed demand is zero; the 14-day replenishment quantity is a descriptive baseline without supplier lead-time or service-level optimization.

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE VIEW {CAT}.retail_gold.customer_cohort_retention AS
 WITH orders AS (
   SELECT customer_id,CAST(date_trunc('month',order_date) AS DATE) AS activity_month,
     order_date,net_revenue FROM {CAT}.retail_silver.fact_orders
   WHERE order_status <> 'Cancelled' AND order_date <= current_date()
 ), first_purchase AS (
   SELECT customer_id,min(activity_month) AS cohort_month FROM orders GROUP BY customer_id
 ), sizes AS (
   SELECT cohort_month,count(*) AS cohort_size FROM first_purchase GROUP BY cohort_month
 ), watermark AS (SELECT max(order_date) AS observed_through FROM orders), periods AS (
   SELECT s.*,w.observed_through,
     explode(sequence(s.cohort_month,CAST(date_trunc('month',w.observed_through) AS DATE),INTERVAL 1 MONTH)) AS activity_month
   FROM sizes s CROSS JOIN watermark w
 ), activity AS (
   SELECT c.cohort_month,o.activity_month,count(DISTINCT o.customer_id) AS active_customers,
     round(sum(o.net_revenue),2) AS net_revenue
   FROM orders o JOIN first_purchase c USING(customer_id) GROUP BY c.cohort_month,o.activity_month
 )
 SELECT p.cohort_month,p.activity_month,CAST(months_between(p.activity_month,p.cohort_month) AS INT) AS month_index,
   p.cohort_size,coalesce(a.active_customers,0) AS active_customers,
   round(100.0*coalesce(a.active_customers,0)/p.cohort_size,2) AS retention_pct,
   coalesce(a.net_revenue,0) AS net_revenue,p.observed_through,
   p.activity_month=CAST(date_trunc('month',p.observed_through) AS DATE) AS is_latest_observed_month
 FROM periods p LEFT JOIN activity a USING(cohort_month,activity_month)
""")
spark.sql(f"""CREATE OR REPLACE VIEW {CAT}.retail_gold.inventory_velocity AS
 WITH bounds AS (
   SELECT max(snapshot_date) AS observed_through
   FROM {CAT}.retail_silver.fact_inventory_daily_movement
 ), velocity AS (
   SELECT i.product_id,i.warehouse_id,b.observed_through,
     least(28,datediff(b.observed_through,min(i.snapshot_date))+1) AS observation_days,
     sum(i.net_quantity) AS current_stock,
     sum(CASE WHEN i.snapshot_date>date_sub(b.observed_through,28) THEN i.total_sold ELSE 0 END) AS trailing_units_sold
   FROM {CAT}.retail_silver.fact_inventory_daily_movement i CROSS JOIN bounds b
   GROUP BY i.product_id,i.warehouse_id,b.observed_through
 ), rates AS (
   SELECT *,trailing_units_sold/nullif(observation_days,0) AS average_daily_units FROM velocity
 )
 SELECT r.*,p.product_name,p.category_name,
   greatest(r.current_stock,0)/nullif(r.average_daily_units,0) AS estimated_days_of_cover,
   greatest(ceil(r.average_daily_units*14)-greatest(r.current_stock,0),0) AS replenishment_baseline_units_14d
 FROM rates r LEFT JOIN {CAT}.retail_silver.dim_products p USING(product_id)
""")

# COMMAND ----------

publish("retail_gold.support_operations", "category priority ticket_status", f"SELECT category, priority, status as ticket_status, COUNT(*) as ticket_count, round(AVG(satisfaction_score),2) as avg_satisfaction, COUNT(CASE WHEN resolved_date IS NOT NULL THEN 1 END) as resolved_count, round(COUNT(CASE WHEN resolved_date IS NOT NULL THEN 1 END)*100.0/COUNT(*),2) as resolution_rate_pct FROM {CAT}.retail_bronze.support_tickets GROUP BY category,priority,status")
print("Created: support_operations")

# COMMAND ----------

# DBTITLE 1,Executive KPI
publish("retail_gold.executive_kpi", "", f"""
WITH cust_stats AS (
  SELECT COUNT(*) AS total_customers,
         COUNT(CASE WHEN status='Active' THEN 1 END) AS active_customers
  FROM {CAT}.retail_silver.dim_customers
),
order_stats AS (
  SELECT SUM(order_attempts) AS order_attempts,
         SUM(total_orders) AS total_orders,
         ROUND(SUM(total_revenue),2) AS total_revenue,
         ROUND(try_divide(SUM(total_revenue), SUM(total_orders)),2) AS avg_order_value
  FROM {CAT}.retail_gold.daily_sales_summary
),
return_stats AS (
  SELECT COUNT(*) AS total_returns FROM {CAT}.retail_silver.fact_returns
),
prod_stats AS (
  SELECT COUNT(CASE WHEN status='Active' THEN 1 END) AS active_products
  FROM {CAT}.retail_silver.dim_products
),
ticket_stats AS (
  SELECT COUNT(CASE WHEN status='open' THEN 1 END) AS open_tickets
  FROM {CAT}.retail_bronze.support_tickets
)
SELECT current_date() AS report_date,
       c.total_customers, c.active_customers,
       o.order_attempts, o.total_orders, o.total_revenue, o.avg_order_value,
       r.total_returns, p.active_products, t.open_tickets
FROM cust_stats c
CROSS JOIN order_stats o
CROSS JOIN return_stats r
CROSS JOIN prod_stats p
CROSS JOIN ticket_stats t
""")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_gold.executive_kpi IS 'Single-row executive KPI snapshot with cross-table aggregates computed via CTE scans'")
print("executive_kpi: 1")

# COMMAND ----------

# DBTITLE 1,Pipeline Run Log
curated_rows = spark.sql(f"SELECT COUNT(DISTINCT order_id) AS n FROM _changed_orders").first().n

# Metric Definitions (documented explicitly for business clarity):
# - net_revenue = order_total - discount_amount - approved_refund_amount (Cancelled orders = 0)
# - avg_order_value (AOV) = AVG(net_revenue) for non-cancelled orders only
# - baseline_3yr_clv = historical revenue run-rate projection (total_revenue / tenure_days * 365 * 3, floor 30 days)
# - recency_risk = rule-based High/Medium/Low based on days_since_last_order (>365/>180/<=180)
# - refund_amount = applies only when return status = 'Approved'

# Add governance comments for key curated tables
for tbl, comment in ([
    ("retail_silver.dim_date", "Calendar dimension: date_key, year, quarter, month, week, day, season"),
    ("retail_silver.dim_customers", "Customer dimension with SCD columns (valid_from, valid_to, is_current)"),
    ("retail_silver.dim_products", "Product dimension with category join, gross margin, and margin_pct"),
    ("retail_silver.fact_orders", "Order fact: refund-aware net revenue with cancelled orders zeroed"),
    ("retail_silver.fact_order_items", "Order line items filtered to positive quantity and price"),
    ("retail_silver.fact_returns", "Return facts with days_to_return computed from order date"),
    ("retail_silver.fact_inventory_daily_movement", "Inventory daily movement: net_quantity, total_received, total_sold per product/warehouse/day"),
    ("retail_gold.daily_sales_summary", "Daily sales KPIs by order_date and channel with refund-aware revenue"),
    ("retail_gold.customer_kpis", "Customer KPIs: order count, revenue, recency, tenure"),
    ("retail_gold.customer_lifetime_value", "CLV: baseline_3yr_clv = historical revenue run-rate projection (not predictive ML), with tier classification (Bronze/Silver/Gold/Platinum)"),
    ("retail_gold.customer_360", "Unified customer view joining KPIs, CLV, and recency_risk (rule-based recency categorization, not ML churn prediction)"),
    ("retail_gold.product_kpis", "Product KPIs: sales, refunds, and reviews aggregated independently to avoid fan-out"),
    ("retail_gold.store_performance", "Store performance: order attempts, revenue, and AOV"),
    ("retail_gold.supplier_performance", "Supplier performance: product count and rating"),
    ("retail_gold.inventory_health", "Inventory health: stock status, reorder flags, and current stock levels"),
    ("retail_gold.support_operations", "Support operations: ticket counts, satisfaction, and resolution rates by category/priority/status"),
] if full_snapshot else []):
    spark.sql(f"COMMENT ON TABLE {CAT}.{tbl} IS '{comment}'")

if has_daily_batch:
    base_counts = {"orders": 30, "order_items": 30, "payments": 30}
    publish_keys = {
        "orders": ("fact_orders", "order_id", ("customer_id", "store_id")),
        "order_items": ("fact_order_items", "item_id", ("order_id", "product_id")),
        "payments": ("fact_payments", "payment_id", ("order_id",)),
    }
    if has_expanded_batch:
        publish_keys.update({
            "returns": ("fact_returns", "return_id", ("order_id", "product_id")),
            "customers": ("dim_customers", "customer_id", ()),
            "products": ("dim_products", "product_id", ()),
        })
    counts = []
    for table, (target, key, required_matches) in publish_keys.items():
        matches = " AND ".join(f"s.{column} <=> b.{column}" for column in (key, *required_matches))
        counts.append(f"""
        SELECT b._batch_id AS batch_id, '{table}' AS dataset, COUNT(s.{key}) AS row_count,
               COUNT(DISTINCT s.{key}) AS ids
        FROM {CAT}.retail_bronze.{table} b LEFT JOIN {CAT}.retail_silver.{target} s ON {matches}
        WHERE b._batch_id IN ({batch_sql}) GROUP BY b._batch_id
        """)
    totals = spark.sql(" UNION ALL ".join(counts)).collect()
    actual = {(row.batch_id, row.dataset): (row.row_count, row.ids) for row in totals}
    for batch in batches:
        if batch.batch_id == "snapshot_v1":
            continue
        expected = EXPANDED_V1_COUNTS if batch.batch_id.startswith("expanded_v1_") else base_counts
        if sum(expected.values()) != batch.expected_rows or any(
            actual.get((batch.batch_id, name)) != (rows, rows) for name, rows in expected.items()
        ):
            raise RuntimeError(f"Silver reconciliation failed for {batch.batch_id}")
if batch_ids:
    spark.sql(f"""
    MERGE INTO {MANIFEST} m USING (
      SELECT explode(candidate_batch_ids) AS batch_id FROM {PUBLICATION}
      WHERE dataset_group = 'retail_silver_gold' AND publication_id = :invocation AND status = 'TRANSFORMING'
    ) p ON m.batch_id = p.batch_id
    WHEN MATCHED AND m.status = 'BRONZE_WRITTEN' THEN UPDATE SET status = 'TRANSFORMED'
    """, args={"invocation": RUN_ID})
spark.sql(f"""
UPDATE {PUBLICATION} SET status = 'VERIFYING'
WHERE dataset_group = 'retail_silver_gold' AND publication_id = :invocation AND status = 'TRANSFORMING'
""", args={"invocation": RUN_ID})
verification = read_publication(spark, PUBLICATION)
if verification is None or verification.publication_id != RUN_ID or verification.status != "VERIFYING":
    raise RuntimeError("Curation publication changed before quality verification.")
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES ('{RUN_ID}','02_silver_gold_pipeline','silver_gold','SUCCEEDED',{curated_rows},timestamp('{_silver_start}'),current_timestamp(),{round((datetime.now(timezone.utc).replace(tzinfo=None) - _silver_start).total_seconds(), 2)},'{PROJECT_VERSION}','free-edition','')
""")
print(f"Silver & Gold complete. Incremental order rows: {curated_rows:,}")
