"""Read-only, versioned monetary candidate and historical comparison tooling.

No persistent table, checkpoint, publication marker or reader is mutated. The
returned frames are candidates only. Source Delta identities/versions and the
existing publication are checked before and after native dry-run materialization.
"""

from datetime import date
from contextlib import contextmanager
from decimal import Decimal, localcontext
import hashlib
import json
import re
from uuid import uuid4
from pathlib import Path

from retail_monetary_contract import (
    CONTRACT_VERSION, AMOUNT_SQL_TYPE, AGGREGATE_SQL_TYPE, RATE_SQL_TYPE, MAX_AGGREGATE,
    money_sql, money_is_valid_sql, observed_decimal_sql, rate_sql,
    rate_is_valid_sql, round_money_sql, decimal_zero_sql, money_ratio_sql,
)

# True means strictly positive after cent rounding; False permits zero.
MONEY_INPUTS = {
    "products": {"price": True, "cost": False},
    "orders": {"order_total": True, "discount_amount": False, "tax_amount": False},
    "order_items": {"unit_price": True, "line_total": True},
    "payments": {"amount": True},
    "returns": {"refund_amount": False},
    "inventory_events": {"unit_cost": False},
}
SOURCE_KEYS = {
    "products": "product_id", "orders": "order_id", "order_items": "item_id",
    "payments": "payment_id", "returns": "return_id", "inventory_events": "event_id",
    "categories": "category_id", "customers": "customer_id", "stores": "store_id",
    "product_reviews": "review_id", "support_tickets": "ticket_id",
}
SOURCE_FOREIGN_KEYS = {
    "products": {"category_id": "categories"},
    "orders": {"customer_id": "customers", "store_id": "stores"},
    "order_items": {"order_id": "orders", "product_id": "products"},
    "payments": {"order_id": "orders"},
    "returns": {"order_id": "orders", "product_id": "products"},
    "inventory_events": {"product_id": "products"},
    "product_reviews": {"product_id": "products"},
}
SOURCE_DATES = {
    "orders": "order_date", "payments": "payment_date", "returns": "return_date",
    "customers": "registration_date",
}
OUTPUT_KEYS = {
    "dim_products": ["product_id"], "fact_orders": ["order_id"],
    "fact_order_items": ["item_id"], "fact_payments": ["payment_id"],
    "fact_returns": ["return_id"], "daily_sales_summary": ["order_date", "channel"],
    "customer_kpis": ["customer_id"], "customer_lifetime_value": ["customer_id"],
    "customer_360": ["customer_id"], "product_kpis": ["product_id"],
    "store_performance": ["store_id"], "executive_kpi": ["report_date"],
}
OUTPUT_MONEY = {
    "dim_products": ["price", "cost", "gross_margin"],
    "fact_orders": ["order_total", "discount_amount", "tax_amount", "net_sales_before_refunds", "approved_refund_amount", "net_revenue"],
    "fact_order_items": ["unit_price", "line_total", "net_line_total"],
    "fact_payments": ["amount"], "fact_returns": ["refund_amount"],
    "daily_sales_summary": ["total_revenue", "avg_order_value", "total_discounts"],
    "customer_kpis": ["total_revenue", "avg_order_value"],
    "customer_lifetime_value": ["historical_revenue", "avg_order_value", "baseline_3yr_clv"],
    "customer_360": ["total_revenue", "avg_order_value", "baseline_3yr_clv"],
    "product_kpis": ["price", "total_revenue", "approved_refunds"],
    "store_performance": ["total_revenue", "avg_order_value"],
    "executive_kpi": ["total_revenue", "avg_order_value"],
}
# These are the only non-currency fields whose types intentionally change.
# All other reader fields, especially business keys, retain their exact type.
OUTPUT_DECIMAL_RATIOS = {
    "dim_products": {"margin_pct": AGGREGATE_SQL_TYPE.lower()},
    "fact_order_items": {"discount_pct": RATE_SQL_TYPE.lower()},
    "product_kpis": {"margin_pct": AGGREGATE_SQL_TYPE.lower()},
}


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Invalid monetary migration identifier")
    return value


def profile_and_project(frame, table):
    """One bounded aggregate per source; no source rows are collected."""
    from pyspark.sql import functions as F
    if table not in SOURCE_KEYS:
        raise ValueError("Unknown monetary migration source")
    money = MONEY_INPUTS.get(table, {})
    required = {SOURCE_KEYS[table], *money, *SOURCE_FOREIGN_KEYS.get(table, {})}
    if table in SOURCE_DATES: required.add(SOURCE_DATES[table])
    if table == "order_items": required.update(("discount_pct", "quantity"))
    if table in ("orders", "payments"): required.add("currency")
    if table in ("orders", "returns"): required.add("status")
    if not required <= set(frame.columns):
        raise ValueError(f"Missing monetary migration source columns for {table}")
    stats = [F.count(F.lit(1)).alias("rows"),
             F.countDistinct(SOURCE_KEYS[table]).alias("distinct_keys"),
             F.count(F.col(SOURCE_KEYS[table])).alias("non_null_keys")]
    stats.append(F.count(F.when(F.trim(F.col(SOURCE_KEYS[table]).cast("string")) == "", 1)).alias("blank_key_invalid"))
    if table in SOURCE_DATES:
        stats.append(F.count(F.when(F.expr(f"TRY_CAST({SOURCE_DATES[table]} AS DATE)").isNull(), 1)).alias("date_invalid"))
    projections = {name: F.col(name) for name in frame.columns}
    for name, positive in money.items():
        converted = F.expr(money_sql(name))
        stats += [F.count(F.when(~F.expr(money_is_valid_sql(name, positive)), 1)).alias(name + "_invalid"),
                  F.count(F.when(F.expr(observed_decimal_sql(name)) != converted, 1)).alias(name + "_rounded"),
                  F.max(F.expr(observed_decimal_sql(name))).cast("string").alias(name + "_max_observed")]
        projections[name] = converted.alias(name)
    if table == "order_items":
        stats.append(F.count(F.when(~F.expr(rate_is_valid_sql("discount_pct")), 1)).alias("discount_pct_invalid"))
        projections["discount_pct"] = F.expr(rate_sql("discount_pct")).alias("discount_pct")
        stats.append(F.count(F.when(~F.coalesce(F.expr(
            "quantity > 0 AND quantity = TRY_CAST(quantity AS BIGINT)"), F.lit(False)), 1)).alias("quantity_invalid"))
    if table in ("orders", "payments"):
        stats.append(F.count(F.when(~F.coalesce(F.col("currency") == "USD", F.lit(False)), 1)).alias("currency_invalid"))
    if table == "orders":
        stats.append(F.count(F.when(~F.coalesce(F.col("status").isin(
            "Processing", "Shipped", "Completed", "Returned", "Cancelled"), F.lit(False)), 1)).alias("status_invalid"))
        stats.append(F.count(F.when(F.expr(observed_decimal_sql("discount_amount")) >
                                   F.expr(observed_decimal_sql("order_total")), 1)).alias("discount_exceeds_total_invalid"))
    if table == "returns":
        stats.append(F.count(F.when(~F.coalesce(F.col("status").isin("Approved", "Pending", "Rejected"), F.lit(False)), 1)).alias("status_invalid"))
    result = frame.agg(*stats).first().asDict()
    result["source_types"] = {field.name: field.dataType.simpleString() for field in frame.schema if field.name in money or field.name == "discount_pct"}
    if result["rows"] != result["distinct_keys"] or result["rows"] != result["non_null_keys"]:
        raise ValueError(f"Null or duplicate {table} business keys block the monetary candidate")
    invalid = {key: value for key, value in result.items() if key.endswith("_invalid") and value}
    if invalid:
        raise ValueError(f"Monetary candidate rejected {table} input counts: {invalid}")
    # Fail before aggregate computation if even a conservative source-wide sum
    # could exceed the candidate capacity. Revenue is nonnegative and no larger
    # than gross; validated keys below prevent join multiplication. The largest
    # CLV multiplier is 1095/30 = 36.5. This prevents NULL aggregate overflow from
    # being mistaken for a legitimate COALESCE-to-zero empty population.
    bounds = {}
    with localcontext() as context:
        context.prec = 60
        for name in money:
            maximum = Decimal(result[name + "_max_observed"] or "0") + Decimal("0.005")
            bound = maximum * result["rows"]
            multiplier = Decimal("36.5") if table == "orders" and name == "order_total" else Decimal(1)
            if bound * multiplier > MAX_AGGREGATE:
                raise ValueError(f"Monetary aggregate capacity exceeded for {table}.{name}")
            bounds[name] = str(bound)
    result["conservative_aggregate_bounds"] = bounds
    return frame.select(*projections.values()), result


def candidate_queries(v, as_of_date):
    """Candidate equivalents of every monetary Silver/Gold projection in notebook02.

    Legacy metric names/grains are preserved: daily unique_customers counts
    attempts; store unique_customers counts recognized orders. Cancelled orders
    recognize zero. Approved refunds are subtracted, with a zero revenue floor.
    Taxes are retained as source amounts and excluded from recognized revenue.
    """
    if type(as_of_date) is not date:
        raise ValueError("A fixed as-of calendar date is required")
    d = f"DATE '{as_of_date.isoformat()}'"
    z = decimal_zero_sql(); za = decimal_zero_sql(True)
    amount = lambda x: round_money_sql(x)
    total = lambda x: round_money_sql(x, True)
    b = lambda name: v["bronze_" + name]
    q = {}
    q["dim_products"] = f"""SELECT p.product_id,p.name product_name,p.category_id,c.name category_name,p.supplier_id,
      p.price,p.cost,{amount('p.price-p.cost')} gross_margin,
      TRY_CAST(ROUND((p.price-p.cost)/p.price*CAST(100 AS DECIMAL(3,0)),2) AS DECIMAL(22,2)) margin_pct,
      p.sku,p.weight_kg,p.status FROM {b('products')} p LEFT JOIN {b('categories')} c ON p.category_id=c.category_id"""
    q["fact_orders"] = f"""WITH refunds AS (SELECT order_id,SUM(CASE WHEN status='Approved' THEN refund_amount ELSE {z} END) refunded
      FROM {b('returns')} GROUP BY order_id)
      SELECT o.order_id,o.customer_id,o.store_id,CAST(date_format(TRY_CAST(o.order_date AS DATE),'yyyyMMdd') AS INT) order_date_key,
      TRY_CAST(o.order_date AS DATE) order_date,o.status order_status,o.channel,o.order_total,o.discount_amount,o.tax_amount,
      {amount('o.order_total-o.discount_amount')} net_sales_before_refunds,
      {amount(f'COALESCE(r.refunded,{za})')} approved_refund_amount,
      CASE WHEN o.status='Cancelled' THEN {z} ELSE {amount(f'GREATEST(o.order_total-o.discount_amount-COALESCE(r.refunded,{za}),{za})')} END net_revenue,
      o.currency,o._batch_id,o._run_id FROM {b('orders')} o LEFT JOIN refunds r ON o.order_id=r.order_id
      WHERE o.customer_id IS NOT NULL AND o.order_total>0"""
    q["fact_order_items"] = f"""SELECT item_id,order_id,product_id,quantity,unit_price,line_total,discount_pct,
      {amount('line_total*(CAST(1 AS DECIMAL(3,2))-discount_pct)')} net_line_total
      FROM {b('order_items')} WHERE quantity>0 AND unit_price>0"""
    q["fact_payments"] = f"""SELECT payment_id,order_id,amount,method,status payment_status,
      TRY_CAST(payment_date AS DATE) payment_date,currency,transaction_ref FROM {b('payments')} WHERE amount>0"""
    q["fact_returns"] = f"""SELECT r.return_id,r.order_id,r.product_id,r.reason,TRY_CAST(r.return_date AS DATE) return_date,
      r.refund_amount,r.status return_status,datediff(TRY_CAST(r.return_date AS DATE),TRY_CAST(o.order_date AS DATE)) days_to_return
      FROM {b('returns')} r LEFT JOIN {b('orders')} o ON r.order_id=o.order_id"""
    q["daily_sales_summary"] = f"""SELECT order_date,channel,COUNT(DISTINCT order_id) order_attempts,
      COUNT(DISTINCT CASE WHEN order_status<>'Cancelled' THEN order_id END) total_orders,
      COUNT(DISTINCT customer_id) unique_customers,{total('SUM(net_revenue)')} total_revenue,
      {money_ratio_sql("SUM(CASE WHEN order_status<>'Cancelled' THEN net_revenue END)", "COUNT(CASE WHEN order_status<>'Cancelled' THEN net_revenue END)")} avg_order_value,
      {total(f"SUM(CASE WHEN order_status<>'Cancelled' THEN discount_amount ELSE {z} END)")} total_discounts,
      COUNT(CASE WHEN order_status='Cancelled' THEN 1 END) cancelled_orders
      FROM {v['fact_orders']} GROUP BY order_date,channel"""
    q["customer_kpis"] = f"""SELECT c.customer_id,concat(c.first_name,' ',c.last_name) full_name,c.customer_segment,c.country,c.status,
      TRY_CAST(c.registration_date AS DATE) registration_date,c.loyalty_points,
      COUNT(DISTINCT CASE WHEN o.order_status<>'Cancelled' THEN o.order_id END) total_orders,
      {total(f'COALESCE(SUM(o.net_revenue),{za})')} total_revenue,
      COALESCE({money_ratio_sql("SUM(CASE WHEN o.order_status<>'Cancelled' THEN o.net_revenue END)", "COUNT(CASE WHEN o.order_status<>'Cancelled' THEN o.net_revenue END)")},{za}) avg_order_value,
      COALESCE(MAX(CASE WHEN o.order_status<>'Cancelled' THEN o.order_date END),TRY_CAST(c.registration_date AS DATE)) last_order_date,
      datediff({d},COALESCE(MAX(CASE WHEN o.order_status<>'Cancelled' THEN o.order_date END),TRY_CAST(c.registration_date AS DATE))) days_since_last_order,
      datediff({d},TRY_CAST(c.registration_date AS DATE)) tenure_days
      FROM {b('customers')} c LEFT JOIN {v['fact_orders']} o ON c.customer_id=o.customer_id
      GROUP BY c.customer_id,c.first_name,c.last_name,c.customer_segment,c.country,c.status,c.registration_date,c.loyalty_points"""
    q["customer_lifetime_value"] = f"""SELECT customer_id,full_name,customer_segment,total_revenue historical_revenue,total_orders,avg_order_value,tenure_days,
      CASE WHEN tenure_days>=0 THEN {total('total_revenue*CAST(1095 AS DECIMAL(4,0))/CAST(GREATEST(tenure_days,30) AS DECIMAL(10,0))')} ELSE {za} END baseline_3yr_clv,
      'historical_run_rate_floor_30d' clv_method,
      CASE WHEN total_revenue>=5000 THEN 'Platinum' WHEN total_revenue>=2000 THEN 'Gold' WHEN total_revenue>=500 THEN 'Silver' ELSE 'Bronze' END clv_tier
      FROM {v['customer_kpis']}"""
    q["customer_360"] = f"""SELECT c.customer_id,c.full_name,c.customer_segment,c.country,c.status,c.total_orders,c.total_revenue,c.avg_order_value,
      c.days_since_last_order,c.tenure_days,c.loyalty_points,l.baseline_3yr_clv,l.clv_tier,
      CASE WHEN c.days_since_last_order>365 THEN 'High' WHEN c.days_since_last_order>180 THEN 'Medium' ELSE 'Low' END recency_risk
      FROM {v['customer_kpis']} c LEFT JOIN {v['customer_lifetime_value']} l ON c.customer_id=l.customer_id"""
    q["product_kpis"] = f"""WITH sales AS (SELECT i.product_id,COUNT(DISTINCT i.order_id) order_count,SUM(i.quantity) total_units_sold,
      SUM(i.net_line_total) sales_before_refunds FROM {v['fact_order_items']} i JOIN {v['fact_orders']} o ON i.order_id=o.order_id
      WHERE o.order_status<>'Cancelled' GROUP BY i.product_id),
      refunds AS (SELECT product_id,SUM(CASE WHEN return_status='Approved' THEN refund_amount ELSE {z} END) approved_refunds
      FROM {v['fact_returns']} GROUP BY product_id), reviews AS (SELECT product_id,AVG(rating) avg_review_rating,COUNT(*) review_count FROM {b('product_reviews')} GROUP BY product_id)
      SELECT p.product_id,p.product_name,p.category_name,p.price,p.margin_pct,p.status,COALESCE(s.order_count,0) order_count,COALESCE(s.total_units_sold,0) total_units_sold,
      {total(f'GREATEST(COALESCE(s.sales_before_refunds,{za})-COALESCE(rf.approved_refunds,{za}),{za})')} total_revenue,
      {total(f'COALESCE(rf.approved_refunds,{za})')} approved_refunds,r.avg_review_rating,COALESCE(r.review_count,0) review_count
      FROM {v['dim_products']} p LEFT JOIN sales s ON p.product_id=s.product_id LEFT JOIN refunds rf ON p.product_id=rf.product_id LEFT JOIN reviews r ON p.product_id=r.product_id"""
    q["store_performance"] = f"""SELECT s.store_id,s.name store_name,s.city,s.state,s.store_type,COUNT(DISTINCT o.order_id) order_attempts,
      COUNT(DISTINCT CASE WHEN o.order_status<>'Cancelled' THEN o.order_id END) total_orders,
      COUNT(DISTINCT CASE WHEN o.order_status<>'Cancelled' THEN o.customer_id END) unique_customers,
      {total(f'COALESCE(SUM(o.net_revenue),{za})')} total_revenue,
      COALESCE({money_ratio_sql("SUM(CASE WHEN o.order_status<>'Cancelled' THEN o.net_revenue END)", "COUNT(CASE WHEN o.order_status<>'Cancelled' THEN o.net_revenue END)")},{za}) avg_order_value
      FROM {b('stores')} s LEFT JOIN {v['fact_orders']} o ON s.store_id=o.store_id GROUP BY s.store_id,s.name,s.city,s.state,s.store_type"""
    q["executive_kpi"] = f"""WITH orders AS (SELECT SUM(order_attempts) order_attempts,SUM(total_orders) total_orders,
      {total('SUM(total_revenue)')} total_revenue,{money_ratio_sql('SUM(total_revenue)', 'SUM(total_orders)')} avg_order_value FROM {v['daily_sales_summary']}),
      customers AS (SELECT COUNT(*) total_customers,COUNT(CASE WHEN status='Active' THEN 1 END) active_customers FROM {b('customers')}),
      returns AS (SELECT COUNT(*) total_returns FROM {v['fact_returns']}),products AS (SELECT COUNT(CASE WHEN status='Active' THEN 1 END) active_products FROM {v['dim_products']}),
      tickets AS (SELECT COUNT(CASE WHEN status='open' THEN 1 END) open_tickets FROM {b('support_tickets')})
      SELECT {d} report_date,c.*,o.*,r.*,p.*,t.* FROM customers c CROSS JOIN orders o CROSS JOIN returns r CROSS JOIN products p CROSS JOIN tickets t"""
    return q


@contextmanager
def build_candidate(spark, sources, as_of_date, run_id=None):
    """Keep session views alive until every lazy action completes inside ``with``.

    Spark Connect resolves SQL view names at execution time. Callers must finish
    comparisons, fingerprints and candidate writes before leaving this context.
    """
    run_id = run_id or uuid4().hex
    if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("Candidate run ID must be 32 lowercase hex characters")
    if set(sources) != set(SOURCE_KEYS):
        raise ValueError("Supply the exact reviewed Bronze source set")
    views = {name: f"retail_money_{run_id}_{name}" for name in [*("bronze_" + n for n in SOURCE_KEYS), *OUTPUT_KEYS]}
    created = []; profiles = {}; outputs = {}
    try:
        for name, frame in sources.items():
            projected, profiles[name] = profile_and_project(frame, name)
            projected.createTempView(views["bronze_" + name]); created.append(views["bronze_" + name])
            if name in MONEY_INPUTS: outputs["bronze_" + name] = projected
        for name, references in SOURCE_FOREIGN_KEYS.items():
            for foreign_key, target in references.items():
                # Unique STRING keys '01' and '1' both match BIGINT 1 under
                # Spark coercion. Type equality is required before checking
                # membership, otherwise a later join can multiply revenue.
                if sources[name].schema[foreign_key].dataType != sources[target].schema[SOURCE_KEYS[target]].dataType:
                    raise ValueError(f"Foreign-key type mismatch for {name}.{foreign_key}")
                if sources[name].join(sources[target].select(SOURCE_KEYS[target]),
                                      sources[name][foreign_key] == sources[target][SOURCE_KEYS[target]],
                                      "left_anti").limit(1).count():
                    raise ValueError(f"Unmatched {name}.{foreign_key} blocks the monetary candidate")
        for name, query in candidate_queries(views, as_of_date).items():
            frame = spark.sql(query)
            frame.createTempView(views[name]); created.append(views[name]); outputs[name] = frame
        yield outputs, profiles
    finally:
        for name in reversed(created): spark.catalog.dropTempView(name)


def _delta_identity(spark, table):
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    if detail is None or history is None or detail.format.lower() != "delta" or not detail.id:
        raise RuntimeError("Monetary migration requires retained Delta source identities")
    return {"table": table, "table_id": detail.id, "version": int(history.version)}


def compare_candidate(candidate, legacy, name):
    """Materialize bounded comparison statistics, retaining no customer rows."""
    from functools import reduce
    from pyspark.sql import functions as F
    keys, monetary = OUTPUT_KEYS[name], OUTPUT_MONEY[name]
    if set(candidate.columns) != set(legacy.columns):
        raise RuntimeError(f"Candidate reader column contract differs for {name}")
    expected_type = AMOUNT_SQL_TYPE.lower() if name.startswith(("dim_", "fact_")) else AGGREGATE_SQL_TYPE.lower()
    converted_types = dict(OUTPUT_DECIMAL_RATIOS.get(name, {}))
    for column in monetary:
        # Product price is an atomic amount even inside the product Gold mart.
        converted_types[column] = AMOUNT_SQL_TYPE.lower() if name == "product_kpis" and column == "price" else expected_type
    for column in candidate.columns:
        target = converted_types.get(column)
        if target is not None:
            if candidate.schema[column].dataType.simpleString() != target:
                raise RuntimeError(f"Unexpected candidate decimal type for {name}.{column}")
        elif candidate.schema[column].dataType != legacy.schema[column].dataType:
            raise RuntimeError(f"Non-monetary column type changed for {name}.{column}")
    for label, frame in (("candidate", candidate), ("legacy", legacy)):
        if frame.groupBy(*keys).count().where("count > 1").limit(1).count():
            raise RuntimeError(f"Duplicate {label} comparison keys for {name}")
    null_checks = []
    for column in monetary:
        allowed_null = F.lit(False)
        if column == "avg_order_value" and name in ("daily_sales_summary", "executive_kpi"):
            allowed_null = F.coalesce(F.col("total_orders"), F.lit(0)) == 0
        if column == "total_revenue" and name == "executive_kpi":
            allowed_null = F.col("order_attempts").isNull()
        null_checks.append(F.count(F.when(F.col(column).isNull() & ~allowed_null, 1)).alias(column))
    if any(candidate.agg(*null_checks).first().asDict().values()):
        raise RuntimeError(f"Candidate derived monetary overflow/null for {name}")
    # Preserve all columns so non-money drift (counts, grains, dates, categories)
    # remains visible. Null-safe keys match the existing batch MERGE contract.
    left = candidate.withColumn("_money_row_present", F.lit(True)).alias("candidate")
    right = legacy.withColumn("_money_row_present", F.lit(True)).alias("legacy")
    condition = reduce(lambda a, b: a & b, [left[key].eqNullSafe(right[key]) for key in keys])
    pairs = left.join(right, condition, "full")
    stats = [F.count(F.lit(1)).alias("comparison_rows"),
             F.count(F.when(F.col("legacy._money_row_present").isNull(), 1)).alias("candidate_only_keys"),
             F.count(F.when(F.col("candidate._money_row_present").isNull(), 1)).alias("legacy_only_keys")]
    for column in candidate.columns:
        new, old = F.col("candidate." + column), F.col("legacy." + column)
        if column in monetary:
            old = F.expr(f"TRY_CAST(ROUND({observed_decimal_sql('legacy.' + column)},2) AS {AGGREGATE_SQL_TYPE})")
            stats.append(F.sum(F.abs(new - old)).cast("string").alias(column + "_absolute_delta"))
            stats.append(F.count(F.when(F.col("legacy." + column).isNotNull() & old.isNull(), 1)).alias(column + "_legacy_conversion_invalid"))
        elif column in converted_types:
            # Comparing DECIMAL to DOUBLE directly casts back to floating point
            # and can hide an actual changed hundredth in a large margin.
            old = F.expr(observed_decimal_sql('legacy.' + column))
        stats.append(F.count(F.when(~new.eqNullSafe(old), 1)).alias(column + "_changed_rows"))
    return {"metrics": pairs.agg(*stats).first().asDict(),
            "candidate_schema": candidate.schema.simpleString(), "legacy_schema": legacy.schema.simpleString()}


def run_money_dry_run(spark, catalog, as_of_date):
    """Native read-only entry point; never applies a schema or reader migration.

    All inputs and legacy comparisons use explicit Delta versions. Any source
    ID/version, ingestion-manifest or publication change invalidates the report.
    Running this against a workspace requires separately authorized data access.
    """
    from retail_publication import read_publication
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Monetary reconciliation requires an explicit UTC Spark session")
    catalog = _identifier(catalog)
    if type(as_of_date) is not date:
        raise ValueError("A fixed as-of calendar date is required")
    publication_table = f"{catalog}.retail_monitoring.curation_publication"
    before = read_publication(spark, publication_table)
    if before is None or before.status != "PUBLISHED":
        raise RuntimeError("A completed legacy publication is required for monetary comparison")
    relations = {"bronze_" + n: f"{catalog}.retail_bronze.{n}" for n in SOURCE_KEYS}
    relations.update({n: f"{catalog}.retail_{'silver' if n.startswith(('dim_', 'fact_')) else 'gold'}.{n}" for n in OUTPUT_KEYS})
    relations["manifest"] = f"{catalog}.retail_monitoring.ingestion_manifest"
    relations["publication"] = publication_table
    identities = {name: _delta_identity(spark, table) for name, table in relations.items()}
    pinned = {name: spark.read.option("versionAsOf", value["version"]).table(value["table"]) for name, value in identities.items()}
    if pinned["manifest"].where("status IS NULL OR status <> 'CURATED'").limit(1).count():
        raise RuntimeError("Finish all ingestion/curation work before monetary comparison")
    manifest = pinned["manifest"]
    if manifest.where("batch_id IS NULL").limit(1).count() or manifest.groupBy("batch_id").count().where("count > 1").limit(1).count():
        raise RuntimeError("Invalid ingestion manifest membership blocks monetary comparison")
    source_batch_counts = {}
    for name in SOURCE_KEYS:
        frame = pinned["bronze_" + name]
        if "_batch_id" not in frame.columns or frame.join(manifest.select("batch_id"),
                frame["_batch_id"] == manifest["batch_id"], "left_anti").limit(1).count():
            raise RuntimeError(f"Unpublished {name} source membership blocks monetary comparison")
        # At most 1,000 completed batches: fail before collecting an unbounded
        # history receipt. A larger retained history requires a reviewed budget.
        groups = frame.groupBy("_batch_id").count().orderBy("_batch_id").limit(1001).collect()
        if len(groups) > 1000:
            raise RuntimeError("Monetary history receipt exceeds 1,000 batch groups")
        source_batch_counts[name] = {row._batch_id: row['count'] for row in groups}
    with build_candidate(spark, {n: pinned["bronze_" + n] for n in SOURCE_KEYS}, as_of_date) as (outputs, profiles):
        comparisons = {}
        for name in OUTPUT_KEYS:
            comparisons[name] = compare_candidate(outputs[name], pinned[name], name)
        from retail_candidate_materialization import output_content_evidence
        content = output_content_evidence(outputs)
        if any(_delta_identity(spark, value["table"]) != value for value in identities.values()) or read_publication(spark, publication_table) != before:
            raise RuntimeError("Source identity/version/publication changed during monetary dry-run")
        receipt = {"contract": CONTRACT_VERSION, "as_of_date": as_of_date.isoformat(),
                   "candidate_content": content,
                   "publication_id": before.publication_id, "publication_version": before.published_version,
                   "sources": identities, "source_batch_counts": source_batch_counts,
                   "input_profiles": profiles, "comparisons": comparisons,
                   "candidate_outputs": {name: frame.schema.jsonValue() for name, frame in outputs.items()},
                   "status": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL", "persistent_mutations": False,
                   "historical_precision_recovered": False, "spark_version": spark.version,
                   "module_sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in (
                       Path(__file__), Path(__file__).with_name("retail_monetary_contract.py"),
                       Path(__file__).with_name("retail_candidate_materialization.py"))}}
        receipt["receipt_sha256"] = hashlib.sha256(json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return receipt


def prepare_money_candidate(spark, receipt, target_catalog, *, approval_reference=None, opt_in=False):
    """Rebuild the exact approved dry-run input versions for isolated preparation.

    This wrapper defaults to a read-only plan. An explicit approval reference
    and opt-in are both required to create isolated candidate objects. This
    function never changes active readers, schedules, tables or checkpoints.
    """
    from retail_candidate_materialization import materialize_candidate, prepare_candidate_plan
    if not isinstance(receipt, dict):
        raise ValueError("Provide the exact monetary dry-run receipt")
    recorded = receipt.get("receipt_sha256")
    payload = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
    actual = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if (recorded != actual or receipt.get("contract") != CONTRACT_VERSION
            or receipt.get("status") != "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL"
            or receipt.get("spark_version") != spark.version):
        raise RuntimeError("Monetary dry-run receipt is modified or from a different contract/runtime")
    expected_modules = (Path(__file__), Path(__file__).with_name("retail_monetary_contract.py"),
                        Path(__file__).with_name("retail_candidate_materialization.py"))
    if receipt.get("module_sha256") != {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in expected_modules}:
        raise RuntimeError("Monetary implementation changed after the dry-run")
    identities = receipt.get("sources", {})
    expected_keys = {*("bronze_" + name for name in SOURCE_KEYS), *OUTPUT_KEYS, "manifest", "publication"}
    if set(identities) != expected_keys:
        raise RuntimeError("Incomplete monetary source identity receipt")
    for identity in identities.values():
        if not isinstance(identity, dict) or not re.fullmatch(
                r"[A-Za-z_][A-Za-z0-9_]*\.retail_(bronze|silver|gold|monitoring)\.[A-Za-z_][A-Za-z0-9_]*",
                identity.get("table", "")) or _delta_identity(spark, identity["table"]) != identity:
            raise RuntimeError("Monetary source identity/version changed after the dry-run")
    pinned = {name: spark.read.option("versionAsOf", identities["bronze_" + name]["version"]).table(
        identities["bronze_" + name]["table"]) for name in SOURCE_KEYS}
    with build_candidate(spark, pinned, date.fromisoformat(receipt["as_of_date"])) as (outputs, profiles):
        if profiles != receipt["input_profiles"]:
            raise RuntimeError("Monetary input profile changed after the dry-run")
        if opt_in is False:
            return prepare_candidate_plan(outputs, receipt, target_catalog, "money")
        return materialize_candidate(spark, outputs, receipt, target_catalog, "money",
                                     approval_reference=approval_reference, opt_in=opt_in)
