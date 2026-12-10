# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 · Bronze Ingestion — Free Edition E2E v4.0
# MAGIC Initializes a fixed historical snapshot on a clean catalog, adopts a complete existing snapshot, and incrementally loads one deterministic order batch per UTC business date.
# MAGIC 
# MAGIC The generator enforces stronger realism: age-aware order states, coherent payment state, cancelled orders are never shipped, every `Returned` order has an approved purchased-product return, inventory begins with opening stock and cannot become physically negative, refunds are capped to purchased net value, and verified reviews are tied to completed/returned purchases.

# COMMAND ----------

# DBTITLE 1,Bronze Setup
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
import uuid, random
from datetime import datetime, timedelta, date, timezone
from decimal import Decimal, ROUND_HALF_UP
from types import SimpleNamespace
from retail_demo_scenarios import EXPANDED_V1_COUNTS, expanded_v1, require_isolated_scenario
from pyspark.sql import Row
from pyspark.sql.functions import lit

dbutils.widgets.text("business_date", "", "UTC date (YYYY-MM-DD)")
dbutils.widgets.dropdown("scenario_profile", "baseline", ["baseline", "expanded_v1"], "Scenario profile")
dbutils.widgets.dropdown("scenario_revision", "1", ["1", "2"], "Expanded scenario revision")
dbutils.widgets.dropdown("catch_up", "false", ["false", "true"], "Fill gaps up to the requested date")
dbutils.widgets.dropdown("reconcile_batch", "false", ["false", "true"], "Reconcile an existing batch")
requested = dbutils.widgets.get("business_date").strip()
scenario_requested = dbutils.widgets.get("scenario_profile") == "expanded_v1"
if scenario_requested:
    require_isolated_scenario(CAT, requested, dbutils.widgets.get("catch_up") == "true")

spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_ID = str(uuid.uuid4())[:8]
_bronze_start = datetime.now(timezone.utc).replace(tzinfo=None)
NOW = _bronze_start
SEED = 42
BASE = date(2026, 9, 21)
HISTORICAL_TIME = datetime.combine(BASE, datetime.min.time())
business_date = date.fromisoformat(requested) if requested else NOW.date()
if business_date <= BASE or business_date > NOW.date():
    raise ValueError("The batch business date must be after the historical anchor and through the current UTC date.")
if scenario_requested and business_date <= BASE + timedelta(days=1):
    raise ValueError("Expanded scenario dates must follow the historical snapshot and its return lag.")


def rng(i, offset=0):
    return random.Random(SEED + i + offset)


BRONZE = f"{CAT}.retail_bronze"
MANIFEST = f"{CAT}.retail_monitoring.ingestion_manifest"
SNAPSHOT = "snapshot_v1"
BASELINE_TABLES = {
    "categories", "suppliers", "stores", "products", "customers", "orders",
    "order_items", "payments", "shipments", "inventory_events", "returns",
    "clickstream_events", "support_tickets", "product_reviews", "knowledge_documents",
}
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {MANIFEST} (
  batch_id STRING NOT NULL, business_date DATE NOT NULL, status STRING NOT NULL,
  expected_rows BIGINT NOT NULL, started_at TIMESTAMP NOT NULL,
  bronze_completed_at TIMESTAMP, curated_completed_at TIMESTAMP
) USING DELTA
""")

def start_batch(batch_id, business_date, expected_rows):
    spark.sql(f"""
    MERGE INTO {MANIFEST} t
    USING (SELECT :batch_id AS batch_id, :business_date AS business_date,
                  :expected_rows AS expected_rows) s
    ON t.batch_id = s.batch_id
    WHEN NOT MATCHED THEN INSERT
      (batch_id, business_date, status, expected_rows, started_at)
      VALUES (s.batch_id, s.business_date, 'STARTED', s.expected_rows, current_timestamp())
    """, args={"batch_id": batch_id, "business_date": business_date, "expected_rows": expected_rows})

def finish_bronze(batch_id):
    spark.sql(f"""
    UPDATE {MANIFEST} SET status = 'BRONZE_WRITTEN', bronze_completed_at = current_timestamp()
    WHERE batch_id = :batch_id AND status = 'STARTED'
    """, args={"batch_id": batch_id})

def save(df, table):
    (df.withColumn("_batch_id", lit(SNAPSHOT))
       .withColumn("_run_id", lit(RUN_ID))
       .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
       .write.format("delta").mode("overwrite")
       .saveAsTable(f"{BRONZE}.{table}"))




# COMMAND ----------

def initialize_snapshot():
    save(spark.createDataFrame([
      ("CAT001","Electronics","Phones and computers"),("CAT002","Clothing","Apparel"),
      ("CAT003","Home & Kitchen","Household"),("CAT004","Sports","Sports and outdoors"),
      ("CAT005","Books","Books and media"),("CAT006","Beauty","Health and beauty"),
      ("CAT007","Toys","Toys and games"),("CAT008","Food","Grocery"),
    ], ["category_id","name","description"]), "categories")
    print("categories: 8")

    SNAMES = ["Apex","Nexus","Prime","Global","Delta","Pacific","Atlantic","Summit","Pinnacle","Elite"]
    SCOUNTRIES = ["US","CN","DE","IN","JP","GB","FR","CA","AU","BR"]
    sup = [Row(supplier_id=f"SUP{i:04d}", name=f"{rng(i,100).choice(SNAMES)} Corp {i}",
               country=rng(i,100).choice(SCOUNTRIES), contact_email=f"sup{i}@supply.com",
               rating=round(rng(i,100).uniform(2.5,5.0),1), lead_time_days=rng(i,100).randint(3,30),
               status=rng(i,100).choice(["Active","Active","Active","Inactive"])) for i in range(1,151)]
    save(spark.createDataFrame(sup), "suppliers")
    print(f"suppliers: {len(sup)}")

    STORE_LOCS = [
        ("New York","NY"),("Los Angeles","CA"),("Chicago","IL"),("Houston","TX"),
        ("Phoenix","AZ"),("Philadelphia","PA"),("San Antonio","TX"),("San Diego","CA")
    ]
    stores = []
    for i in range(1,51):
        r = rng(i,500)
        city, state = r.choice(STORE_LOCS)
        stores.append(Row(store_id=f"STR{i:04d}", name=f"RetailHub Store {i}", city=city, state=state,
                          country="US", store_type=r.choice(["Flagship","Standard","Express","Outlet"]),
                          size_sqft=r.randint(2000,50000),
                          opened_date=str(date(2010+r.randint(0,13), r.randint(1,12), r.randint(1,28))),
                          status="Active"))
    save(spark.createDataFrame(stores), "stores")
    print(f"stores: {len(stores)}")

    PNAMES = ["Pro","Plus","Max","Ultra","Mini","Lite","Elite","Smart","Classic","Premium"]
    PTYPES = ["Widget","Device","Kit","Pack","Set","Bundle","System","Unit","Module","Hub"]
    prods = []
    for i in range(1,1001):
        r = rng(i,1000)
        bp = round(r.uniform(5.0,999.99),2)
        prods.append(Row(product_id=f"PRD{i:05d}", name=f"{r.choice(PNAMES)} {r.choice(PTYPES)} {i}",
                         category_id=f"CAT{r.randint(1,8):03d}", supplier_id=f"SUP{r.randint(1,150):04d}",
                         price=bp, cost=round(bp*r.uniform(0.3,0.7),2), sku=f"SKU{i:07d}",
                         weight_kg=round(r.uniform(0.1,25.0),2),
                         status=r.choice(["Active","Active","Active","Discontinued"]),
                         created_date=str(date(2019+r.randint(0,5), r.randint(1,12), r.randint(1,28)))))
    save(spark.createDataFrame(prods), "products")
    print(f"products: {len(prods)}")

    FNAMES = ["James","Mary","John","Patricia","Robert","Jennifer","Michael","Linda","William","Barbara","David","Susan","Richard","Jessica","Joseph","Sarah","Thomas","Karen","Charles","Lisa"]
    LNAMES = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Wilson","Moore"]
    SEGS   = ["Premium","Standard","Basic","VIP","Standard","Standard"]
    CUSTOMER_LOCS = [
        ("US","New York"),("US","Los Angeles"),("US","Chicago"),("US","Houston"),("US","Phoenix"),
        ("CA","Toronto"),("GB","London"),("AU","Sydney"),("DE","Berlin"),("FR","Paris"),("MX","Mexico City")
    ]
    custs  = []
    for i in range(1,10001):
        r = rng(i,2000)
        country, city = r.choice(CUSTOMER_LOCS)
        custs.append(Row(customer_id=f"C{i:07d}", first_name=r.choice(FNAMES), last_name=r.choice(LNAMES),
                         email=f"user{i}@{'gmail' if i%3==0 else 'yahoo' if i%3==1 else 'outlook'}.com",
                         phone=f"555-{r.randint(1000000,9999999)}",
                         date_of_birth=str(date(1960+r.randint(0,45), r.randint(1,12), r.randint(1,28))),
                         customer_segment=r.choice(SEGS),
                         registration_date=str(BASE - timedelta(days=r.randint(0,2000))),
                         country=country, city=city,
                         status=r.choice(["Active","Active","Active","Inactive","Churned"]),
                         loyalty_points=r.randint(0,50000)))
    save(spark.createDataFrame(custs), "customers")
    print(f"customers: {len(custs)}")

    CHANS   = ["web","mobile","store","mobile","web"]
    CIDS    = [f"C{i:07d}" for i in range(1,10001)]
    SIDS    = [f"STR{i:04d}" for i in range(1,51)]
    orders  = []
    for i in range(1,30001):
        r = rng(i,5000)
        order_dt = BASE - timedelta(days=r.randint(0,730))
        age = (BASE - order_dt).days
        if age == 0:
            status = r.choice(["Processing","Processing","Cancelled"])
        elif age <= 2:
            status = r.choice(["Processing","Shipped","Shipped","Cancelled"])
        elif age <= 7:
            status = r.choice(["Shipped","Completed","Completed","Cancelled"])
        else:
            status = r.choice(["Completed","Completed","Completed","Completed","Returned","Cancelled"])
        orders.append(Row(order_id=f"ORD{i:08d}", customer_id=r.choice(CIDS), store_id=r.choice(SIDS),
                          order_date=str(order_dt), status=status, channel=r.choice(CHANS),
                          order_total=0.0, discount_amount=0.0, tax_amount=0.0, currency="USD"))
    save(spark.createDataFrame(orders), "orders")
    ORDER_DATES = {o.order_id: date.fromisoformat(o.order_date) for o in orders}
    ORDER_CUSTOMERS = {o.order_id: o.customer_id for o in orders}
    ORDER_STATUS = {o.order_id: o.status for o in orders}
    print(f"orders: {len(orders)}")

    from collections import defaultdict

    PIDS = [f"PRD{i:05d}" for i in range(1,1001)]
    OIDS = [f"ORD{i:08d}" for i in range(1,30001)]
    PRICE_BY_PID = {p.product_id: float(p.price) for p in prods}
    ORDER_PRODUCTS = defaultdict(list)
    ORDER_PRODUCT_NET = defaultdict(float)
    items = []
    for i in range(1,75001):
        r = rng(i,10000)
        oid = OIDS[i-1] if i <= len(OIDS) else r.choice(OIDS)
        pid = r.choice(PIDS)
        qty = r.randint(1,10)
        price = PRICE_BY_PID[pid]
        discount_pct = round(r.uniform(0,0.3),2)
        line_total = round(qty*price,2)
        items.append(Row(item_id=f"ITM{i:09d}", order_id=oid, product_id=pid,
                         quantity=qty, unit_price=price, line_total=line_total,
                         discount_pct=discount_pct))
        ORDER_PRODUCTS[oid].append(pid)
        ORDER_PRODUCT_NET[(oid,pid)] += round(line_total*(1-discount_pct),2)
    save(spark.createDataFrame(items), "order_items")

    spark.sql(f"""
    MERGE INTO {CAT}.retail_bronze.orders AS o
    USING (
      SELECT order_id, ROUND(SUM(line_total),2) AS item_total,
             ROUND(SUM(line_total * discount_pct),2) AS discount_total
      FROM {CAT}.retail_bronze.order_items GROUP BY order_id
    ) AS i ON o.order_id = i.order_id
    WHEN MATCHED THEN UPDATE SET
      o.order_total = i.item_total,
      o.discount_amount = i.discount_total,
      o.tax_amount = ROUND((i.item_total - i.discount_total) * 0.08, 2)
    """)
    financial_rows = spark.sql(f"""
        SELECT order_id, ROUND(order_total-discount_amount+tax_amount,2) AS payable
        FROM {CAT}.retail_bronze.orders
        WHERE order_id RLIKE '^ORD[0-9]{{8}}

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

# Only the requested date needs a local receipt. Historical catch-up is
# determined in SQL and returns at most the configured daily batch budget.
known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        first_daily = spark.sql(f"""
        SELECT min(business_date) AS first_day FROM {MANIFEST}
        WHERE batch_id RLIKE '^daily_[0-9]{{8}}
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    # Bound the generated calendar and collect only the earliest pending dates.
    if (business_date - anchor).days > 36600:
        raise RuntimeError("Catch-up calendar exceeds the reviewed 100-year bound")
    dates = [row.business_date for row in spark.sql(f"""
    WITH daily AS (
      SELECT business_date, count(*) AS copies, max(status) AS status
      FROM {MANIFEST} WHERE batch_id RLIKE '^daily_[0-9]{{8}}
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date = :through
LIMIT 2
""", args={"through": business_date}).collect()
if len(known_rows) > 1:
    raise RuntimeError("Ambiguous receipt for the requested business date")
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date <= :through
        """, args={"through": business_date}).first().first_day
        anchor = (first_daily - timedelta(days=1) if first_daily
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date = :through
LIMIT 2
""", args={"through": business_date}).collect()
if len(known_rows) > 1:
    raise RuntimeError("Ambiguous receipt for the requested business date")
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

        AND business_date <= :through GROUP BY business_date
    ), calendar AS (
      SELECT explode(CASE WHEN :anchor < :through
        THEN sequence(date_add(:anchor,1), :through, interval 1 day)
        ELSE CAST(array() AS ARRAY<DATE>) END) AS business_date
    ), pending AS (
      SELECT c.business_date FROM calendar c LEFT JOIN daily d USING(business_date)
      WHERE d.business_date IS NULL OR d.status = 'STARTED' OR d.copies <> 1
      UNION
      SELECT business_date FROM daily WHERE business_date <= :anchor
        AND (status = 'STARTED' OR copies <> 1)
    )
    SELECT business_date FROM pending ORDER BY business_date LIMIT {MAX_DAILY_BATCHES}
    """, args={"anchor": anchor, "through": business_date}).collect()]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date = :through
LIMIT 2
""", args={"through": business_date}).collect()
if len(known_rows) > 1:
    raise RuntimeError("Ambiguous receipt for the requested business date")
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date <= :through
        """, args={"through": business_date}).first().first_day
        anchor = (first_daily - timedelta(days=1) if first_daily
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
 AND business_date = :through
LIMIT 2
""", args={"through": business_date}).collect()
if len(known_rows) > 1:
    raise RuntimeError("Ambiguous receipt for the requested business date")
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")

    """).limit(len(OIDS) + 1).collect()
    ORDER_PAYABLES = {r["order_id"]: float(r["payable"]) for r in financial_rows}
    if len(financial_rows) != len(OIDS) or set(ORDER_PAYABLES) != set(OIDS):
        raise RuntimeError("Initial order financial records do not match the bounded baseline")
    del financial_rows
    print(f"order_items: {len(items)} | order headers reconciled: {len(ORDER_PAYABLES)}")

    PMETHODS = ["credit_card","debit_card","paypal","apple_pay","bank_transfer"]
    pays = []
    for i in range(1,32001):
        r = rng(i,20000)
        if i <= len(OIDS):
            oid = OIDS[i-1]
            # Treat status as the current state of the primary payment: all live orders are paid;
            # cancelled orders are represented as refunded rather than as recognized revenue.
            status = "Refunded" if ORDER_STATUS[oid] == "Cancelled" else "Completed"
            amount = ORDER_PAYABLES[oid]
        else:
            # Extra rows represent failed payment attempts and do not create fake recognized revenue.
            oid = r.choice(OIDS)
            status = "Failed"
            amount = ORDER_PAYABLES[oid]
        pay_date = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        pays.append(Row(payment_id=f"PAY{i:08d}", order_id=oid,
                        amount=max(round(amount,2),0.01), method=r.choice(PMETHODS), status=status,
                        payment_date=str(pay_date), currency="USD", transaction_ref=f"TXN{i:010d}"))
    save(spark.createDataFrame(pays), "payments")
    print(f"payments: {len(pays)} | primary payment state reconciled to order status")

    CARRIERS = ["FedEx","UPS","USPS","DHL","Amazon Logistics"]
    SHIP_ELIGIBLE_OIDS = [oid for oid in OIDS if ORDER_STATUS[oid] != "Cancelled"]
    ships = []
    for i in range(1,28001):
        r = rng(i,30000)
        oid = SHIP_ELIGIBLE_OIDS[(i-1) % len(SHIP_ELIGIBLE_OIDS)]
        order_status = ORDER_STATUS[oid]
        sd = min(BASE, ORDER_DATES[oid] + timedelta(days=r.randint(0,2)))
        eta = sd + timedelta(days=r.randint(1,7))
        if order_status == "Processing":
            status, actual = "Processing", None
        elif order_status == "Shipped":
            status = "Delivered" if eta <= BASE and r.random() < 0.35 else "In Transit"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2)))) if status == "Delivered" else None
        else:
            status = "Delivered"
            actual = min(BASE, max(sd, eta + timedelta(days=r.randint(-1,2))))
        ships.append(Row(shipment_id=f"SHP{i:08d}", order_id=oid,
                         carrier=r.choice(CARRIERS), tracking_number=f"TRK{i:012d}",
                         status=status, ship_date=str(sd), estimated_delivery=str(eta),
                         actual_delivery=str(actual) if actual else None,
                         weight_kg=round(r.uniform(0.1,50.0),2)))
    save(spark.createDataFrame(ships), "shipments")
    print(f"shipments: {len(ships)} | cancelled orders shipped: 0 by construction")

    WAREHOUSES = ["WH001","WH002","WH003","WH004","WH005"]
    ITYPES     = ["receipt","sale","adjustment","return","transfer"]
    invs = []
    opening_pairs = [(pid, wh) for pid in PIDS for wh in WAREHOUSES]
    running_stock = {}
    for i in range(1,40001):
        r = rng(i,40000)
        if i <= len(opening_pairs):
            pid, wh = opening_pairs[i-1]
            event_type, qty, event_dt = "receipt", r.randint(150,500), BASE - timedelta(days=730)
        else:
            pid, wh = r.choice(PIDS), r.choice(WAREHOUSES)
            current = running_stock.get((pid,wh),0)
            event_type = r.choice(ITYPES)
            if event_type in ("receipt","return"):
                qty = r.randint(1,200)
            elif event_type == "sale":
                if current <= 0:
                    event_type, qty = "receipt", r.randint(25,150)
                else:
                    qty = -r.randint(1,min(50,current))
            else:  # adjustment / transfer leg
                if current <= 0 or r.random() >= 0.5:
                    qty = r.randint(1,80)
                else:
                    qty = -r.randint(1,min(80,current))
            event_dt = BASE - timedelta(days=r.randint(0,729))
        running_stock[(pid,wh)] = running_stock.get((pid,wh),0) + qty
        if running_stock[(pid,wh)] < 0:
            raise AssertionError(f"Negative generated stock for {(pid,wh)}")
        invs.append(Row(event_id=f"INV{i:08d}", product_id=pid, warehouse_id=wh,
                        event_type=event_type, quantity=qty, event_date=str(event_dt),
                        unit_cost=round(r.uniform(1.0,500.0),2)))
    save(spark.createDataFrame(invs), "inventory_events")
    print(f"inventory_events: {len(invs)} | opening stock pairs: {len(opening_pairs)} | negative final stock: 0")

    REASONS = ["Defective","Wrong item","Changed mind","Size issue","Quality issue","Damaged shipping"]
    from collections import defaultdict
    eligible_by_order = defaultdict(list)
    for (oid,pid), net_value in ORDER_PRODUCT_NET.items():
        if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned"):
            eligible_by_order[oid].append(pid)

    returned_oids = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] == "Returned"]
    if len(returned_oids) > 5000:
        raise RuntimeError(f"Returned-order count exceeds return-row budget: {len(returned_oids)}")

    selected = []
    used_pairs = set()
    for idx, oid in enumerate(returned_oids, 1):
        candidates = sorted(set(eligible_by_order.get(oid, [])))
        if not candidates:
            raise RuntimeError(f"Returned order has no purchased product: {oid}")
        pid = rng(idx,51000).choice(candidates)
        selected.append((oid,pid,True))
        used_pairs.add((oid,pid))

    remaining_pairs = [(oid,pid) for oid,pids in eligible_by_order.items() for pid in sorted(set(pids))
                       if (oid,pid) not in used_pairs]
    return_rng = random.Random(SEED + 50000)
    return_rng.shuffle(remaining_pairs)
    needed = 5000 - len(selected)
    if len(remaining_pairs) < needed:
        raise RuntimeError(f"Not enough eligible order/product pairs for returns: need {needed}, have {len(remaining_pairs)}")
    selected.extend((oid,pid,False) for oid,pid in remaining_pairs[:needed])

    rets = []
    for i, (oid,pid,forced_returned) in enumerate(selected, 1):
        r = rng(i,50000)
        age_days = (BASE - ORDER_DATES[oid]).days
        return_dt = ORDER_DATES[oid] + timedelta(days=r.randint(1, min(60, age_days)))
        purchased_net = max(0.01, round(ORDER_PRODUCT_NET[(oid,pid)],2))
        refund_amount = min(round(purchased_net * r.uniform(0.25,1.0),2), purchased_net)
        return_status = "Approved" if forced_returned else r.choice(["Approved","Approved","Pending","Rejected"])
        rets.append(Row(return_id=f"RET{i:07d}", order_id=oid, product_id=pid,
                        reason=r.choice(REASONS), return_date=str(return_dt), refund_amount=refund_amount,
                        status=return_status))
    save(spark.createDataFrame(rets), "returns")
    print(f"returns: {len(rets)} | Returned orders covered by an approved return: {len(returned_oids)}")

    PAGES    = ["home","product","cart","checkout","search","account","wishlist","category"]
    BROWSERS = ["Chrome","Safari","Firefox","Edge","Mobile Safari"]
    ETYPES   = ["view","click","add_to_cart","purchase","search"]
    for batch in range(4):
        s = batch*25000+1; e = s+25000
        clicks = [Row(event_id=f"CLK{i:09d}", session_id=f"SES{rng(i,60000).randint(1,20000):08d}",
                      customer_id=f"C{rng(i,60000).randint(1,10000):07d}",
                      page=rng(i,60000).choice(PAGES), event_type=rng(i,60000).choice(ETYPES),
                      browser=rng(i,60000).choice(BROWSERS),
                      event_timestamp=str(HISTORICAL_TIME-timedelta(days=rng(i,60000).randint(0,90),seconds=rng(i,60000).randint(0,86399))),
                      product_id=rng(i,60000).choice(PIDS) if rng(i,60000).random()>0.5 else None,
                      duration_seconds=rng(i,60000).randint(1,600)) for i in range(s,e)]
        mode = "overwrite" if batch==0 else "append"
        (spark.createDataFrame(clicks)
         .withColumn("_batch_id", lit(SNAPSHOT)).withColumn("_run_id", lit(RUN_ID))
         .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
         .write.format("delta").mode(mode)
         .saveAsTable(f"{CAT}.retail_bronze.clickstream_events"))
        print(f"clickstream batch {batch+1}/4 done")

    TCATS  = ["billing","shipping","product","account","returns","technical"]
    TPRIS  = ["low","medium","high","critical"]
    TSTAT  = ["resolved","resolved","resolved","open","pending","escalated"]
    tkts = []
    for i in range(1,3001):
        r = rng(i,70000)
        created = BASE - timedelta(days=r.randint(0,365))
        status = r.choice(TSTAT)
        resolved = min(BASE, created + timedelta(days=r.randint(0,14))) if status == "resolved" else None
        tkts.append(Row(ticket_id=f"TKT{i:07d}", customer_id=f"C{r.randint(1,10000):07d}",
                        category=r.choice(TCATS), priority=r.choice(TPRIS), status=status,
                        subject=f"Issue with {r.choice(TCATS)} #{i}",
                        created_date=str(created),
                        resolved_date=str(resolved) if resolved else None,
                        satisfaction_score=r.randint(1,5) if r.random()>0.4 else None))
    save(spark.createDataFrame(tkts), "support_tickets")
    print(f"support_tickets: {len(tkts)}")

    REVIEWABLE_OIDS = [oid for oid in OIDS if ORDER_DATES[oid] < BASE and ORDER_STATUS[oid] in ("Completed","Returned")]
    revs = []
    for i in range(1,2001):
        r = rng(i,80000); rating = r.randint(1,5)
        verified = r.random()>0.2
        if verified:
            oid = r.choice(REVIEWABLE_OIDS)
            review_pid = r.choice(ORDER_PRODUCTS[oid])
            review_cid = ORDER_CUSTOMERS[oid]
            earliest_review = ORDER_DATES[oid] + timedelta(days=1)
        else:
            review_pid = r.choice(PIDS); review_cid = f"C{r.randint(1,10000):07d}"
            earliest_review = BASE - timedelta(days=730)
        review_date = earliest_review + timedelta(days=r.randint(0, max(0, (BASE-earliest_review).days)))
        revs.append(Row(review_id=f"REV{i:07d}", product_id=review_pid, customer_id=review_cid,
                        rating=rating, title=f"{'Great' if rating>=4 else 'OK' if rating==3 else 'Poor'} product",
                        body=f"Review #{i}. {'Highly recommend!' if rating>=4 else 'Average quality.'}",
                        review_date=str(review_date), verified_purchase=verified, helpful_votes=r.randint(0,100)))
    save(spark.createDataFrame(revs), "product_reviews")
    print(f"product_reviews: {len(revs)}")

    DTYPES = ["policy","manual","runbook","guide","faq"]
    TOPICS = ["returns","shipping","billing","loyalty","privacy","security","product_care","account","promotions","warranty","international","b2b","sustainability","accessibility","api"]
    docs = []
    for i in range(1,101):
        r = rng(i,90000); topic = TOPICS[i%len(TOPICS)]
        effective = BASE - timedelta(days=r.randint(0,365))
        docs.append(Row(doc_id=f"DOC{i:05d}",
                        title=f"{topic.replace('_',' ').title()} {r.choice(DTYPES).title()} v{r.randint(1,5)}",
                        doc_type=r.choice(DTYPES), topic=topic,
                        content=(f"RetailHub {topic} guidance: customers receive service according to the current policy. "
                                 f"Effective {effective.isoformat()}. Contact support@retailhub.com. Doc ID DOC{i:05d}."),
                        effective_date=str(effective), version=r.randint(1,5), status="Active"))
    save(spark.createDataFrame(docs), "knowledge_documents")
    print(f"knowledge_documents: {len(docs)}")

# COMMAND ----------

# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption
BASELINE_ROWS = 326_308
snapshot = spark.sql(f"SELECT status FROM {MANIFEST} WHERE batch_id = :batch_id",
                     args={"batch_id": SNAPSHOT}).first()
existing = {row.tableName for row in spark.sql(f"SHOW TABLES IN {BRONZE}").collect()}
if snapshot is None:
    present = BASELINE_TABLES & existing
    if present and present != BASELINE_TABLES:
        missing = sorted(BASELINE_TABLES - present)
        raise RuntimeError(f"Existing Bronze snapshot is incomplete; restore the missing tables before adoption: {missing}")
    if present:
        audit_columns = {"_batch_id": "STRING", "_run_id": "STRING", "_ingestion_ts": "TIMESTAMP"}
        for table in sorted(BASELINE_TABLES):
            columns = set(spark.table(f"{BRONZE}.{table}").columns)
            missing_columns = [f"{name} {kind}" for name, kind in audit_columns.items() if name not in columns]
            if missing_columns:
                spark.sql(f"ALTER TABLE {BRONZE}.{table} ADD COLUMNS ({', '.join(missing_columns)})")
        spark.sql(f"""
        INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES (:batch_id, :anchor, 'BRONZE_WRITTEN',
            0, current_timestamp(), current_timestamp(), NULL)
        """, args={"batch_id": SNAPSHOT, "anchor": BASE})
        print("Adopted existing historical Bronze tables.")
    else:
        start_batch(SNAPSHOT, BASE, BASELINE_ROWS)
        initialize_snapshot()
        finish_bronze(SNAPSHOT)
elif snapshot.status == "STARTED":
    # An initial bootstrap can be retried before any daily batch is admitted.
    initialize_snapshot()
    finish_bronze(SNAPSHOT)
elif BASELINE_TABLES - existing:
    raise RuntimeError(f"Bronze tables are missing after initialization: {sorted(BASELINE_TABLES - existing)}")

# COMMAND ----------

# DBTITLE 1,Certify Historical Input Keys and Dates
certification = spark.sql(f"SELECT 1 FROM {MANIFEST} WHERE batch_id = 'history_certified_v2'").first()
if certification is None:
    key_columns = {
        "categories": "category_id", "suppliers": "supplier_id", "stores": "store_id", "products": "product_id",
        "customers": "customer_id", "orders": "order_id", "order_items": "item_id", "payments": "payment_id",
        "shipments": "shipment_id", "inventory_events": "event_id", "returns": "return_id",
        "clickstream_events": "event_id", "support_tickets": "ticket_id", "product_reviews": "review_id",
        "knowledge_documents": "doc_id",
    }
    counts = " UNION ALL ".join(
        f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {BRONZE}.{table} WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')"
        for table, key in key_columns.items()
    )
    failures = spark.sql(f"SELECT dataset FROM ({counts}) WHERE row_count = 0 OR row_count <> key_count").collect()
    if failures:
        raise RuntimeError(f"Historical snapshot has empty or non-unique keys: {[row.dataset for row in failures]}")
    days = spark.sql(f"""
    SELECT MIN(TRY_CAST(order_date AS DATE)) AS first_date, MAX(TRY_CAST(order_date AS DATE)) AS last_date,
       COUNT(DISTINCT TRY_CAST(order_date AS DATE)) AS days,
       COUNT_IF(TRY_CAST(order_date AS DATE) IS NULL OR TRY_CAST(order_date AS DATE) > current_date()) AS invalid
    FROM {BRONZE}.orders WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
    """).first()
    if days.invalid or days.days != (days.last_date - days.first_date).days + 1:
        raise RuntimeError("Historical snapshot contains missing, invalid or future order dates.")
    spark.sql(f"""
    INSERT INTO {MANIFEST} (
          batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at
        ) VALUES ('history_certified_v2', :anchor, 'CURATED', 0,
        current_timestamp(), current_timestamp(), current_timestamp())
    """, args={"anchor": days.last_date})
    print(f"Certified {days.days} observed historical dates across {len(key_columns)} datasets.")

# COMMAND ----------

# DBTITLE 1,Incremental Order Batch
ORDERS_PER_BATCH = 30
MAX_DAILY_BATCHES = 7
CUTOVER = "daily_cutover_v2"

def pending_dates(first_day, last_day, statuses, limit):
    days = []
    while first_day <= last_day and len(days) < limit:
        if statuses.get(first_day) in (None, "STARTED"):
            days.append(first_day)
        first_day += timedelta(days=1)
    return days

batch_id = f"daily_{business_date:%Y%m%d}"
catch_up = dbutils.widgets.get("catch_up") == "true"
reconcile = dbutils.widgets.get("reconcile_batch") == "true"
if reconcile and (not requested or catch_up):
    raise ValueError("Supply one existing business_date with catch_up=false to reconcile it.")

known_rows = spark.sql(f"""
SELECT business_date, status FROM {MANIFEST}
WHERE batch_id RLIKE '^daily_[0-9]{{8}}$' AND business_date <= :through
""", args={"through": business_date}).collect()
known = {row.business_date: row.status for row in known_rows}
if reconcile and not scenario_requested:
    if business_date not in known:
        raise ValueError("The requested batch does not exist.")
    spark.sql(f"""
    UPDATE {MANIFEST}
    SET status = 'STARTED', bronze_completed_at = NULL, curated_completed_at = NULL
    WHERE batch_id = :batch_id AND status IN ('BRONZE_WRITTEN', 'TRANSFORMED', 'CURATED')
    """, args={"batch_id": batch_id})
    known[business_date] = "STARTED"

dates = [] if scenario_requested else pending_dates(business_date, business_date, known, 1)
if catch_up:
    cutover = spark.sql(f"SELECT business_date FROM {MANIFEST} WHERE batch_id = :id",
                        args={"id": CUTOVER}).first()
    if cutover is None:
        snapshot_end = spark.sql(f"""
        SELECT MAX(TO_DATE(order_date)) AS end_date FROM {BRONZE}.orders
        WHERE _batch_id IS NULL OR NOT (_batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$')
        """).first().end_date
        anchor = (min(known) - timedelta(days=1) if known
                  else min(snapshot_end or BASE, business_date - timedelta(days=1)))
        spark.sql(f"""
        MERGE INTO {MANIFEST} t USING (SELECT :id AS batch_id, :anchor AS business_date) s
        ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT
          (batch_id, business_date, status, expected_rows, started_at, bronze_completed_at, curated_completed_at)
          VALUES (s.batch_id, s.business_date, 'CURATED', 0, current_timestamp(), current_timestamp(), current_timestamp())
        """, args={"id": CUTOVER, "anchor": anchor})
    else:
        anchor = cutover.business_date
    dates = pending_dates(anchor + timedelta(days=1), business_date, known, MAX_DAILY_BATCHES)
    # Explicit legacy backfills can predate the automatic cutover.
    previous = sorted(day for day, status in known.items() if day <= anchor and status == "STARTED")
    dates = (previous + dates)[:MAX_DAILY_BATCHES]
    print(f"Scheduled catch-up through {business_date}: {[day.isoformat() for day in dates]}")

remaining = [SimpleNamespace(batch_id=f"daily_{day:%Y%m%d}", business_date=day) for day in dates]
for entry in remaining:
    start_batch(entry.batch_id, entry.business_date, ORDERS_PER_BATCH * 3)

coverage_view = f"{CAT}.retail_monitoring.ingestion_date_coverage"
cover_ddl = "ALTER VIEW" if spark.catalog.tableExists(coverage_view) else "CREATE VIEW"
spark.sql(f"""
{cover_ddl} {coverage_view} AS
WITH dates AS (
SELECT DISTINCT TO_DATE(o.order_date) AS business_date
FROM {BRONZE}.orders o
WHERE (o._batch_id IS NULL OR NOT (o._batch_id RLIKE '^(daily_|expanded_v1_)[0-9]{{8}}$'))
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'snapshot_v1' AND m.status = 'CURATED')
  AND EXISTS (SELECT 1 FROM {MANIFEST} m WHERE m.batch_id = 'history_certified_v2' AND m.status = 'CURATED')
  AND NOT EXISTS (SELECT 1 FROM {MANIFEST} d
                  WHERE d.business_date = TO_DATE(o.order_date) AND d.batch_id RLIKE '^daily_[0-9]{{8}}$')
UNION
SELECT business_date FROM {MANIFEST} WHERE status = 'CURATED' AND batch_id RLIKE '^daily_[0-9]{{8}}$'
)
SELECT business_date FROM dates WHERE EXISTS (
 SELECT 1 FROM {CAT}.retail_monitoring.curation_publication p
 WHERE p.dataset_group = 'retail_silver_gold' AND p.status = 'PUBLISHED'
)
""")

def merge_batch_rows(rows, table, key, batch):
    (spark.createDataFrame(rows)
        .withColumn("_batch_id", lit(batch))
        .withColumn("_run_id", lit(RUN_ID))
        .withColumn("_ingestion_ts", lit(NOW).cast("timestamp"))
        .createOrReplaceTempView("_daily_bronze"))
    fields = [field for field in rows[0].asDict() if field != key]
    changed = " OR ".join(f"NOT (t.{field} <=> s.{field})" for field in fields)
    assignments = ", ".join(f"t.{field} = s.{field}" for field in fields)
    columns = [key, *fields, "_batch_id", "_run_id", "_ingestion_ts"]
    sources = ", ".join(f"s.{column}" for column in columns)
    spark.sql(f"""
    MERGE INTO {BRONZE}.{table} t USING _daily_bronze s ON t.{key} = s.{key}
    WHEN MATCHED AND t._batch_id = s._batch_id AND ({changed}) THEN UPDATE SET {assignments}
    WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({sources})
    """)

# The demo defines one item and one completed payment per synthetic order.
# IDs are disjoint from both the historical snapshot and other business dates.
def charge(new_price, quantity):
    cents = Decimal("0.01")
    gross = Decimal(str(new_price)) * quantity
    discount = (gross * Decimal("0.05")).quantize(cents, rounding=ROUND_HALF_UP)
    tax = ((gross - discount) * Decimal("0.08")).quantize(cents, rounding=ROUND_HALF_UP)
    return float(gross), float(discount), float(tax), float(gross - discount + tax)

prices = {}
if remaining:
    prices = {row.product_id: row.price for row in spark.sql(f"""
        SELECT product_id, price FROM {BRONZE}.products
        WHERE product_id BETWEEN 'PRD00001' AND 'PRD00030'
    """).collect()}
for entry in remaining:
    day = entry.business_date
    date_key = day.strftime("%Y%m%d")
    order_rows, item_rows, payment_rows = [], [], []
    for i in range(1, ORDERS_PER_BATCH + 1):
        product_id = f"PRD{i:05d}"
        random_order = rng(day.toordinal(), i)
        customer_id = f"C{random_order.randint(1, 10000):07d}"
        store_id = f"STR{random_order.randint(1, 50):04d}"
        price = float(prices[product_id])
        qty = random_order.randint(1, 4)
        total, discount, tax, payable = charge(price, qty)
        suffix = f"D{date_key}{i:03d}"
        order_id = "ORD" + suffix
        order_rows.append(Row(order_id=order_id, customer_id=customer_id, store_id=store_id,
            order_date=str(day), status="Completed", channel=random_order.choice(["web", "mobile", "store"]),
            order_total=total, discount_amount=discount, tax_amount=tax, currency="USD"))
        item_rows.append(Row(item_id="ITM" + suffix, order_id=order_id, product_id=product_id,
            quantity=qty, unit_price=price, line_total=total, discount_pct=0.05))
        payment_rows.append(Row(payment_id="PAY" + suffix, order_id=order_id,
            amount=payable, method="credit_card", status="Completed",
            payment_date=str(day), currency="USD", transaction_ref="TXN" + suffix))
    merge_batch_rows(order_rows, "orders", "order_id", entry.batch_id)
    merge_batch_rows(item_rows, "order_items", "item_id", entry.batch_id)
    merge_batch_rows(payment_rows, "payments", "payment_id", entry.batch_id)
    counts = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {BRONZE}.orders WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.order_items WHERE _batch_id = :batch
    UNION ALL SELECT COUNT(*) FROM {BRONZE}.payments WHERE _batch_id = :batch
    """, args={"batch": entry.batch_id}).collect()
    if [row.n for row in counts] != [ORDERS_PER_BATCH] * 3:
        raise RuntimeError(f"Unexpected Bronze row counts for {entry.batch_id}")
    finish_bronze(entry.batch_id)

# COMMAND ----------

# DBTITLE 1,Isolated Expanded Scenario Batch
scenario_rows = 0
if scenario_requested:
    scenario_batch = f"expanded_v1_{business_date:%Y%m%d}"
    revision = int(dbutils.widgets.get("scenario_revision"))
    payload = expanded_v1(business_date, revision)
    if "scenario_revision" not in spark.table(MANIFEST).columns:
        spark.sql(f"ALTER TABLE {MANIFEST} ADD COLUMNS (scenario_revision INT)")
    previous = spark.sql(f"""
    SELECT status, scenario_revision FROM {MANIFEST} WHERE batch_id = :batch
    """, args={"batch": scenario_batch}).first()
    if previous and previous.scenario_revision != revision and not reconcile:
        raise ValueError("Use explicit reconciliation to change a stored scenario revision.")
    if previous is None and (reconcile or revision != 1):
        raise ValueError("Start a new expanded batch at revision 1 before reconciling it.")
    if previous is None:
        spark.sql(f"""
        INSERT INTO {MANIFEST} (batch_id, business_date, status, expected_rows, started_at, scenario_revision)
        VALUES (:batch, :date, 'STARTED', :expected, current_timestamp(), :revision)
        """, args={"batch": scenario_batch, "date": business_date,
                   "expected": sum(EXPANDED_V1_COUNTS.values()), "revision": revision})
    elif reconcile:
        if revision < previous.scenario_revision:
            raise ValueError("Expanded scenario corrections must retain or advance the recorded revision.")
        spark.sql(f"""
        UPDATE {MANIFEST} SET status = 'STARTED', scenario_revision = :revision,
           bronze_completed_at = NULL, curated_completed_at = NULL WHERE batch_id = :batch
        """, args={"batch": scenario_batch, "revision": revision})

    if previous is None or reconcile or previous.status == "STARTED":
        keys = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                "order_items": "item_id", "payments": "payment_id", "returns": "return_id"}
        for table, key in keys.items():
            merge_batch_rows([Row(**row) for row in payload[table]], table, key, scenario_batch)
        checks = " UNION ALL ".join(
            f"SELECT '{table}' AS dataset, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS ids "
            f"FROM {BRONZE}.{table} WHERE _batch_id = :batch" for table, key in keys.items()
        )
        for row in spark.sql(checks, args={"batch": scenario_batch}).collect():
            if row.row_count != EXPANDED_V1_COUNTS[row.dataset] or row.ids != row.row_count:
                raise RuntimeError(f"Expanded Bronze reconciliation failed for {row.dataset}")
        finish_bronze(scenario_batch)
        scenario_rows = sum(EXPANDED_V1_COUNTS.values())
    print(f"Expanded profile batch {scenario_batch} revision {revision}, expected processed rows {scenario_rows}.")

# COMMAND ----------

# DBTITLE 1,Bronze Monitoring
processed_rows = (BASELINE_ROWS if snapshot is not None and snapshot.status == "STARTED"
                  or snapshot is None and not (BASELINE_TABLES & existing) else 0)
processed_rows += len(remaining) * ORDERS_PER_BATCH * 3 + scenario_rows
_bronze_duration = (datetime.now(timezone.utc).replace(tzinfo=None) - _bronze_start).total_seconds()
spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES (:run_id, '01_bronze_ingestion', 'bronze', 'SUCCEEDED', :rows,
    :started, current_timestamp(), :duration, '{PROJECT_VERSION}', 'free-edition', '')
""", args={"run_id": RUN_ID, "rows": processed_rows, "started": _bronze_start, "duration": _bronze_duration})
print(f"Bronze completed {len(remaining)} daily batch(es), {processed_rows:,} expected rows, {_bronze_duration:.2f}s.")
