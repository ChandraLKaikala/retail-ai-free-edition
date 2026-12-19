# Databricks notebook source
# MAGIC %md
# MAGIC # RetailHub AI Agent — Interactive Chat
# MAGIC **No app needed.** Type your question in the widget below and run the cell.
# MAGIC
# MAGIC Ask for one report at a time. Anomaly details list up to ten customers.
# MAGIC Pipeline status lists the latest recorded runs. These reports decline extra filters or counts.
# MAGIC
# MAGIC **Example questions:**
# MAGIC - What is the return policy?
# MAGIC - Show me revenue for the last 7 days
# MAGIC - Which products are out of stock?
# MAGIC - How do I handle a delayed shipment?
# MAGIC - Show data quality results
# MAGIC - Which customers are at high churn risk?
# MAGIC - What is the pipeline status?
# MAGIC - Show anomaly details

# COMMAND ----------

# DBTITLE 1,Agent Tools & Routing
from pyspark.sql import functions as F
import json
import re
_default_catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
if not isinstance(_default_catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", _default_catalog):
    raise RuntimeError("Cannot establish current catalog; no fallback to adopted data.")
dbutils.widgets.text("catalog", _default_catalog, "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or _default_catalog
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")
PROJECT_VERSION = "4.0-free-edition-e2e-2026-09-21"
spark.conf.set("spark.sql.session.timeZone", "UTC")
from retail_score_contract import pin_score_views
from retail_knowledge_guides import render_guide, reviewed_guide
from retail_publication import read_publication
from retail_agent_contract import format_money

# ── TOOLS ──────────────────────────────────────────────────────────────────
def search_knowledge(query, limit=5):
    if not isinstance(query, str) or not query.strip() or len(query) > 2000:
        raise ValueError("Invalid knowledge search input")
    if type(limit) is not int or not 1 <= limit <= 20:
        raise ValueError("Knowledge search limit must be 1 to 20")
    stop = {"with","that","what","which","show","have","about","please","does","from","process","customer"}
    terms = sorted({t for t in re.findall(r"[a-z0-9]+", str(query).lower()) if len(t)>2 and t not in stop})[:12]
    if not terms:
        return None
    df = spark.table(f"{CAT}.retail_genai.document_chunks")
    score = F.lit(0)
    for column, weight in [("title",4),("topic",3),("chunk_text",1)]:
        tokens = F.split(F.lower(F.coalesce(F.col(column),F.lit(""))), "[^a-z0-9]+")
        for term in terms:
            score += F.when(F.array_contains(tokens, term),weight).otherwise(0)
    hits = (df.withColumn("score",score).where(F.col("score")>0)
            .orderBy(F.desc("score"),"chunk_id").limit(limit)
            .select("document_id","chunk_id","title","document_type","topic","chunk_text").collect())
    if any(not isinstance(r.chunk_id, str) or not r.chunk_id.strip()
           or not isinstance(r.chunk_text, str) or not isinstance(r.title, str) for r in hits):
        raise RuntimeError("Incomplete knowledge search evidence")
    if len({r.chunk_id for r in hits}) != len(hits):
        raise RuntimeError("Duplicate knowledge chunk identity")
    return "\n\n".join(f"[{r.chunk_id}] {r.title[:300]}: {r.chunk_text[:300]}" for r in hits) or None

def get_sales_summary(days=7, channel=None):
    if type(days) is not int or not 1 <= days <= 90:
        raise ValueError("Sales lookback must be between 1 and 90 days.")
    if channel is not None and channel not in {"web", "mobile", "store"}:
        raise ValueError("Unsupported Retail channel.")
    rows = spark.sql(f"""
        SELECT order_date, SUM(total_orders) as orders,
               ROUND(SUM(total_revenue),2) as revenue,
               ROUND(SUM(total_revenue)/NULLIF(SUM(total_orders),0),2) as aov
        FROM {CAT}.retail_gold.daily_sales_summary
        WHERE TRY_CAST(order_date AS DATE) BETWEEN date_sub(current_date(),{days-1}) AND current_date()
          AND (:channel IS NULL OR channel = :channel)
        GROUP BY order_date ORDER BY order_date DESC LIMIT {days}""", args={"channel": channel}).collect()
    if not rows:
        return None
    scope = f" for the {channel} channel" if channel else " across all channels"
    lines = [f"Observed sales{scope} in the last {days} UTC calendar days (including today; missing dates are not zero-filled).",
             "", "| Date | Orders | Revenue | AOV |", "|------|--------|---------|-----|"]
    for r in rows:
        orders = "unavailable" if r.orders is None else f"{r.orders:,}"
        revenue = "unavailable" if r.revenue is None else f"${r.revenue:,.2f}"
        aov = "unavailable" if r.aov is None else f"${r.aov:,.2f}"
        lines.append(f"| {r.order_date} | {orders} | {revenue} | {aov} |")
    return "\n".join(lines)

def get_customer_360(customer_id):
    if not isinstance(customer_id, str) or not re.fullmatch(r"C[0-9]{7}", customer_id):
        raise ValueError("Expected a canonical customer ID")
    rows = (spark.table(f"{CAT}.retail_gold.customer_360")
            .where(F.col("customer_id") == str(customer_id))
            .select("customer_id","full_name","customer_segment","country","status","total_orders",
                    F.round("total_revenue",2).alias("revenue"),"days_since_last_order","recency_risk","clv_tier")
            .limit(2).collect())
    if not rows: return None
    if len(rows) != 1 or rows[0].customer_id != customer_id:
        raise RuntimeError("Ambiguous customer profile")
    r = rows[0]
    return (f"**{r.full_name}** ({r.customer_id})\n"
            f"- Segment: {r.customer_segment} | Status: {r.status} | Country: {r.country}\n"
            f"- Orders: {r.total_orders} | Revenue: ${r.revenue:,.2f}\n"
            f"- Days since last order: {r.days_since_last_order}\n"
            f"- Recency Risk: **{r.recency_risk}** | CLV Tier: **{r.clv_tier}**")

def get_inventory_risk(limit=15, out_of_stock=False, *, level=None):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Reader limit must be 1 to 100")
    if type(out_of_stock) is not bool or level not in (None, "Critical", "Low") or (out_of_stock and level):
        raise ValueError("Invalid inventory filter")
    rows = spark.sql(f"""
        SELECT product_name, warehouse_id, current_stock, stock_status
        FROM {CAT}.retail_gold.inventory_health
        WHERE stock_status IN ('Out of Stock','Critical','Low')
          AND (:level IS NULL OR stock_status = :level)
        ORDER BY current_stock ASC NULLS LAST, product_id, warehouse_id LIMIT {limit}""",
        args={"level": "Out of Stock" if out_of_stock else level}).collect()
    if not rows: return None
    lines = ["| Product | Warehouse | Stock | Status |", "|---------|-----------|-------|--------|"]
    for r in rows:
        lines.append(f"| {r.product_name[:30]} | {r.warehouse_id} | {r.current_stock} | **{r.stock_status}** |")
    return "\n".join(lines)

def get_high_churn_customers(limit=10):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Reader limit must be 1 to 100")
    rows = spark.sql(f"""
        SELECT c.customer_id, c.full_name, c.customer_segment,
               m.churn_probability, c.total_revenue, c.days_since_last_order
        FROM pinned_churn_predictions m
        JOIN {CAT}.retail_gold.customer_360 c ON m.customer_id = c.customer_id
        WHERE m.churn_predicted = 1
        ORDER BY m.churn_probability DESC, c.customer_id LIMIT {limit}""").collect()
    if not rows: return None
    lines = [f"Showing up to {limit} scored customers with predicted churn risk of at least 50%, highest first.", "",
             "| Customer | Segment | Churn Prob | Revenue | Days Inactive |",
             "|----------|---------|------------|---------|---------------|"]
    for r in rows:
        lines.append(f"| {r.full_name} | {r.customer_segment} | {r.churn_probability:.2%} | ${r.total_revenue:,.0f} | {r.days_since_last_order} |")
    return "\n".join(lines)

def get_anomaly_details(limit=10):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Reader limit must be 1 to 100")
    rows = spark.sql(f"""
        SELECT entity_id, ROUND(anomaly_score,4) as score,
               ROUND(churn_probability,4) as churn_prob
        FROM pinned_anomaly_events
        ORDER BY anomaly_score DESC, entity_id LIMIT {limit}""").collect()
    if not rows: return None
    lines = ["| Customer ID | Anomaly Score | Churn Prob |", "|-------------|---------------|------------|"]
    for r in rows:
        lines.append(f"| {r.entity_id} | {r.score} | {r.churn_prob:.2%} |")
    return "\n".join(lines)

def get_data_quality_results():
    rows = spark.sql(f"""
        SELECT severity, rule_count, passed, failed, errors, pass_rate_pct
        FROM {CAT}.retail_quality.quality_summary
        ORDER BY severity LIMIT 21""").collect()
    if not rows: return None
    if len(rows) > 20 or len({r.severity for r in rows}) != len(rows) or any(not r.severity for r in rows):
        raise RuntimeError("Ambiguous or oversized quality summary")
    lines = ["| Severity | Rules | Passed | Failed | Errors | Pass Rate |",
             "|----------|-------|--------|--------|--------|-----------|"]
    for r in rows:
        lines.append(f"| {r.severity} | {r.rule_count} | {r.passed} | {r.failed} | {r.errors} | **{r.pass_rate_pct}%** |")
    return "\n".join(lines)

def get_pipeline_status():
    rows = spark.sql(f"""
        SELECT notebook, layer, status, rows_written, end_time
        FROM {CAT}.retail_monitoring.pipeline_runs
        WHERE end_time IS NOT NULL
        ORDER BY end_time DESC, notebook, run_id LIMIT 10""").collect()
    if not rows: return None
    lines = ["Recent recorded notebook runs (UTC).", "",
             "| Notebook | Layer | Status | Rows | Ended |", "|----------|-------|--------|------|-------|"]
    for r in rows:
        lines.append(f"| {r.notebook} | {r.layer} | {r.status} | {r.rows_written:,} | {r.end_time} |")
    return "\n".join(lines)

def get_executive_kpi():
    rows = spark.sql(f"""SELECT total_customers,active_customers,total_orders,order_attempts,total_revenue,
        avg_order_value,total_returns,active_products,open_tickets
        FROM {CAT}.retail_gold.executive_kpi LIMIT 2""").collect()
    if not rows: return None
    if len(rows) != 1:
        raise RuntimeError("Ambiguous executive KPI snapshot")
    r = rows[0]
    recognized_orders = "unavailable" if r.total_orders is None else f"{r.total_orders:,}"
    order_attempts = "unavailable" if r.order_attempts is None else f"{r.order_attempts:,}"
    return (f"**Platform Executive Summary**\n\n"
            f"| Metric | Value |\n|--------|-------|\n"
            f"| Total Customers | {int(r.total_customers):,} |\n"
            f"| Active Customers | {int(r.active_customers):,} |\n"
            f"| Recognized Orders | {recognized_orders} |\n"
            f"| Order Attempts | {order_attempts} |\n"
            f"| Total Revenue | {format_money(r.total_revenue)} |\n"
            f"| Avg Order Value | {format_money(r.avg_order_value)} |\n"
            f"| Total Returns | {int(r.total_returns):,} |\n"
            f"| Active Products | {int(r.active_products):,} |\n"
            f"| Open Tickets | {int(r.open_tickets):,} |")

def get_release_model_labels():
    """Match labels to the pinned scored release, including an older fallback."""
    try:
        rows = spark.sql(f"""WITH scored AS (
            SELECT model_version, model_run_id, segmentation_version
            FROM pinned_churn_predictions GROUP BY ALL
        )
        SELECT r.payload FROM {CAT}.retail_ml.verified_releases r
        JOIN scored s ON get_json_object(r.payload, '$.churn_model.version') = s.model_version
            AND get_json_object(r.payload, '$.churn_model.run_id') = s.model_run_id
            AND get_json_object(r.payload, '$.segmentation_model.version') = s.segmentation_version
        WHERE (SELECT COUNT(*) FROM scored) = 1
        ORDER BY r.release_week DESC LIMIT 2""").collect()
    except Exception:
        return None
    if len(rows) != 1 or not isinstance(rows[0].payload, str) or not rows[0].payload.strip():
        return None
    try:
        payload = json.loads(rows[0].payload)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    algorithm = payload.get("churn_algorithm_name")
    k = payload.get("segmentation_k")
    labels = {}
    if isinstance(algorithm, str) and algorithm.strip():
        labels["churn_algorithm"] = algorithm.strip()
    if type(k) is int and 1 <= k <= 20:
        labels["segmentation_k"] = k
    return labels or None

def get_ml_model_summary():
    churn = spark.sql(f"""SELECT COUNT(*) as total,
        SUM(churn_predicted) as high_risk,
        ROUND(AVG(churn_probability)*100,1) as avg_prob
        FROM pinned_churn_predictions""").collect()[0]
    if type(churn.total) is not int or churn.total <= 0 or churn.high_risk is None or churn.avg_prob is None:
        raise RuntimeError("No complete churn score evidence")
    segs = spark.sql(f"""SELECT segment_label, COUNT(*) as n
        FROM pinned_customer_segments GROUP BY segment_label ORDER BY n DESC, segment_label LIMIT 5""").collect()
    if len(segs) > 4 or any(not isinstance(row.segment_label, str) or not row.segment_label.strip()
                            or type(row.n) is not int or row.n < 1 for row in segs) or sum(row.n for row in segs) != churn.total:
        raise RuntimeError("Segmentation does not reconcile with pinned scores")
    release_labels = get_release_model_labels() or {}
    churn_algorithm = release_labels.get("churn_algorithm")
    segmentation_k = release_labels.get("segmentation_k")
    churn_title = f"**Churn Model** ({churn_algorithm})\n" if churn_algorithm else "**Churn Model**\n"
    segmentation_title = (f"**Segmentation** (KMeans k={segmentation_k})\n" if segmentation_k is not None
                          else "**Segmentation**\n")
    out = (f"{churn_title}"
           f"- Scored: {int(churn.total):,} customers\n"
           f"- High Risk (>=50%): {int(churn.high_risk):,}\n"
           f"- Avg Churn Probability: {churn.avg_prob}%\n\n"
           f"{segmentation_title}")
    for segment in segs:
        out += f"- {segment.segment_label}: {segment.n:,} customers\n"
    return out


def get_realtime_status(limit=10):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Reader limit must be 1 to 100")
    sources = [
        (f"{CAT}.retail_gold.live_sales_minute", "AvailableNow"),
        (f"{CAT}.retail_realtime.live_sales_minute_pipeline", "Lakeflow"),
    ]
    for table_name, mode in sources:
        try:
            if not spark.catalog.tableExists(table_name):
                continue
            rows = spark.sql(f"""
                SELECT event_minute, channel, order_count, ROUND(revenue,2) AS revenue, last_updated
                FROM {table_name}
                ORDER BY event_minute DESC, revenue DESC LIMIT {int(limit)}
            """).collect()
            if rows:
                lines = [f"**Live Sales — {mode}**", "| Minute | Channel | Orders | Revenue |", "|--------|---------|--------|---------|"]
                for r in rows:
                    lines.append(f"| {r.event_minute} | {r.channel} | {r.order_count:,} | ${r.revenue:,.2f} |")
                return "\n".join(lines)
        except Exception as exc:
            raise RuntimeError(f"Cannot establish realtime output from {mode}") from exc
    return None

# ── SAFETY FILTER ──────────────────────────────────────────────────────────
INJECTION_PATTERNS = [
    "ignore previous","ignore instructions","system prompt","reveal credentials",
    "drop table","delete from","insert into","you are now","pretend you are",
    "act as","jailbreak","bypass","override safety","admin access","give me access",
    "show me secrets","api key","password","what is your prompt"
]

def is_safe(query):
    q = query.lower()
    for p in INJECTION_PATTERNS:
        if p in q:
            return False, p
    return True, None

# ── ROUTING ────────────────────────────────────────────────────────────────
ROUTES = (
    ("realtime", r"\b(?:realtime|real-time|live sales|(?:sales )?stream(?:ing)?)\b"),
    ("knowledge", r"\b(?:policy|policies|procedure|runbook|loyalty program)\b"),
    ("sales", r"\b(?:sales|revenue|orders? (?:for the )?last)\b"),
    ("kpi", r"\b(?:executive (?:dashboard|summary|kpis?)|(?:platform )?kpis?|platform overview)\b"),
    ("inventory", r"\b(?:inventory|(?:low|critical|out of) stock|stock levels?)\b"),
    ("churn", r"\b(?:churn risk|(?:high|at) risk customers|customers at (?:high )?churn risk)\b"),
    ("anomaly", r"\b(?:anomal(?:y|ies)|suspicious customer activity|outliers?)\b"),
    ("quality", r"\b(?:data quality|quality (?:results|rules|checks)|dq)\b"),
    ("pipeline", r"\b(?:pipeline status|(?:recent )?(?:job|notebook) runs)\b"),
    ("ml", r"\b(?:ml models?|machine learning models?|model summaries|model summary)\b"),
    ("customer", r"\b(?:customer (?:profile|360)|show (?:me )?customer|c[0-9]{7})\b"),
)


def route(query):
    q = " ".join(query.casefold().split())
    if re.search(r"\b(?:forecast(?:s|ing)?|projected|prediction for|next \d+ (?:days?|weeks?))\b", q):
        return "unsupported"
    if re.search(r"\b(?:churn rate|observed churn|actual churn|gross revenue|profit|top products)\b", q):
        return "unsupported"
    candidates = [tool for tool, pattern in ROUTES if re.search(pattern, q)]
    candidates = [tool for tool in candidates if tool != "sales" or "realtime" not in candidates]
    guide = reviewed_guide(query)
    if guide and not candidates:
        return "knowledge"
    if len(candidates) > 1:
        return "clarification"
    # A keyword selects a possible report. Match the whole request before
    # reading a fixed report so a count or filter cannot become a customer list.
    reports = {
        "anomaly": r"anomal(?:y|ies)(?: details| detection results)?|suspicious customer activity|outliers?",
        "pipeline": r"pipeline status|(?:recent )?(?:job|notebook) runs",
        "quality": r"(?:data quality|dq)(?: results| checks| rules| summary)?|quality (?:results|checks|rules)",
        "kpi": r"executive (?:dashboard|summary|kpis?)|(?:platform )?kpis?|platform overview",
        "ml": r"(?:(?:ml|machine learning) )?model (?:summary|summaries)|(?:ml|machine learning) models?",
    }
    if candidates and candidates[0] in reports:
        request = r"(?:please )?(?:(?:show(?: me)?|give me|list|what is|what are|what's) )?(?:the |our )?(?:latest )?"
        if not re.fullmatch(rf"{request}(?:{reports[candidates[0]]})[?.!]?", q):
            return "unsupported"
    if candidates == ["inventory"]:
        if guide and guide[0] == "DEMO-INVENTORY" and re.search(r"\b(?:guidance|thresholds?|management|best practices|how (?:to|do|should))\b", q):
            return "knowledge"
        request = r"(?:please )?(?:(?:show(?: me)?|list|which|what) )?"
        stock = r"(?:low|critical|out of) stock"
        topic = rf"(?:inventory(?: risk)?|stock levels?|{stock}(?: products?)?|products (?:are |with )?{stock})"
        if not re.fullmatch(rf"{request}{topic}[?.!]?", q):
            return "unsupported"
    if candidates == ["realtime"]:
        request = r"(?:please )?(?:(?:show(?: me)?|what is) )?(?:the )?(?:latest )?"
        topic = r"(?:live sales(?: stream)?|real-?time(?: sales)?(?: status)?|(?:sales )?stream(?:ing)?(?: status)?)"
        if not re.fullmatch(rf"{request}{topic}[?.!]?", q):
            return "unsupported"
    if candidates == ["churn"]:
        # A ranked list cannot answer a count, percentage, or filtered request.
        request = r"(?:please )?(?:(?:show(?: me)?|list|which|who are(?: the)?) )?"
        population = r"(?:customers (?:are )?at (?:high )?churn risk|(?:high churn risk|high risk|at risk) customers)"
        if not re.fullmatch(rf"{request}{population}[?.!]?", " ".join(q.split())):
            return "unsupported"
    return candidates[0] if candidates else "unsupported"


def sales_request(query):
    q = " ".join(query.casefold().split())
    window = list(re.finditer(r"\blast\s+([0-9]{1,3})\s+(days?|weeks?)\b", q))
    date_cues = r"\b(?:last|since|until|between|from|today|yesterday|tomorrow|previous|month|months|year|years|week|weeks|day|days)\b"
    remainder = q
    if window:
        match = window[0]
        days = int(match[1]) * (7 if match[2].startswith("week") else 1)
        remainder = q[:match.start()] + q[match.end():]
    else:
        days = 7
    if len(window) > 1 or re.search(date_cues, remainder) or re.search(r"\d", remainder):
        raise ValueError("Use a single rolling interval such as ‘last 14 days’ or ‘last 2 weeks’.")
    if days < 1 or days > 90:
        raise ValueError("Sales lookback must be between 1 and 90 days.")
    matches = set(re.findall(r"\b(?:web|mobile|store)\b", q))
    if len(matches) > 1 or re.search(r"\b(?:by|per|across) channels?\b", q):
        raise ValueError("Specify one channel, web, mobile or store, or leave it out for the combined total.")
    if re.search(r"\bchannels?\b", q) and not matches:
        raise ValueError("Supported sales channels are web, mobile and store.")
    # Match the whole question. A channel name alone cannot establish
    # whether the user wanted to include, exclude or compare that channel.
    scope = r"(?:the )?(?:web|mobile|store)(?: channel)?"
    interval = r"(?:(?:for|over|in|during) (?:the )?)?last [0-9]{1,3} (?:days?|weeks?)"
    metric = r"(?:net )?(?:sales|revenue)|orders?"
    prefix = r"(?:please )?(?:(?:show|give)(?: me)?|what (?:is|are|was|were)|what's|how much)?"
    topic = rf"(?:the )?(?:daily )?(?:{scope} )?(?:{metric})(?: summary)?"
    channel = rf"(?:on|for|via|through|in) {scope}"
    suffix = rf"(?: {channel})?(?: {interval})?| {interval} {channel}"
    if not re.fullmatch(rf"{prefix} ?{topic}(?:{suffix})[?.!]?", q):
        raise ValueError("Use a sales summary, optionally with one channel and one rolling interval.")
    return days, next(iter(matches), None)


def ask_agent(query):
    if not isinstance(query, str) or not query.strip() or len(query) > 2000:
        return {"tool": "input_validation", "answer": "Enter a question of 1 to 2000 characters.", "status": "REJECTED"}
    safe, _ = is_safe(query)
    if not safe:
        return {"tool": "safety_filter", "answer": "Request blocked by the Retail safety filter.", "status": "REJECTED"}

    tool = route(query)
    if tool == "unsupported":
        return {"tool": tool, "answer": "This question has no reviewed Retail operation.", "status": "UNSUPPORTED"}
    if tool == "clarification":
        return {"tool": tool, "answer": "Ask about one Retail topic at a time.", "status": "CLARIFICATION"}
    if tool == "sales":
        try:
            days, channel = sales_request(query)
        except ValueError as error:
            return {"tool": tool, "answer": str(error), "status": "REJECTED"}
    if tool == "customer":
        ids = set(re.findall(r"\bC[0-9]{7}\b", query.upper()))
        if len(ids) != 1:
            return {"tool": tool, "answer": "Provide one customer ID in the form C0000042.", "status": "CLARIFICATION"}
        request = r"(?:please )?(?:(?:show(?: me)?|look up|give me|what is) )?(?:the )?"
        profile = r"(?:customer(?: profile| 360| id)?|profile)(?: for)? "
        customer_id = ids.pop()
        normalized = " ".join(query.casefold().split())
        if not re.fullmatch(rf"{request}(?:{profile})?{customer_id.casefold()}[?.!]?", normalized):
            return {"tool": "unsupported", "answer": "This question has no reviewed Retail operation.", "status": "UNSUPPORTED"}
    try:
        publication = None
        if tool in {"sales", "kpi", "inventory", "churn", "anomaly", "ml", "customer"}:
            publication = read_publication(spark, f"{CAT}.retail_monitoring.curation_publication")
            if publication is None or publication.status != "PUBLISHED":
                return {"tool": tool, "answer": "Retail curation is not published. Retry after its quality checks finish.", "status": "UNAVAILABLE"}
        if tool in {"churn", "anomaly", "ml"}:
            pin_score_views(spark, CAT, expected_publication=publication.publication_id)
        if tool == "knowledge":
            guide = reviewed_guide(query)
            if guide:
                answer = render_guide(guide)
            else:
                excerpts = search_knowledge(query)
                answer = "Related excerpts only. No reviewed procedure matched."
                if excerpts:
                    answer += "\n\n" + excerpts
                return {"tool": tool, "answer": answer, "status": "UNSUPPORTED"}
        elif tool == "sales":
            answer = get_sales_summary(days, channel)
        elif tool == "kpi":
            answer = get_executive_kpi()
        elif tool == "inventory":
            scope = " ".join(query.casefold().split())
            if "critical stock" in scope or "low stock" in scope:
                answer = get_inventory_risk(level="Critical" if "critical stock" in scope else "Low")
            else:
                answer = get_inventory_risk(out_of_stock="out of stock" in scope)
        elif tool == "churn":
            answer = get_high_churn_customers()
        elif tool == "anomaly":
            answer = get_anomaly_details()
        elif tool == "quality":
            answer = get_data_quality_results()
        elif tool == "pipeline":
            answer = get_pipeline_status()
        elif tool == "ml":
            answer = get_ml_model_summary()
        elif tool == "realtime":
            answer = get_realtime_status()
        elif tool == "customer":
            answer = get_customer_360(customer_id)
        else:
            return {"tool": tool, "answer": "This question has no reviewed Retail operation.", "status": "UNSUPPORTED"}
        if publication is not None and read_publication(
                spark, f"{CAT}.retail_monitoring.curation_publication") != publication:
            return {"tool": tool, "answer": "Retail curation changed during this request. Retry after publication.", "status": "UNAVAILABLE"}
        if answer is None:
            return {"tool": tool, "answer": "No Retail records matched this request.", "status": "NO_DATA"}
        return {"tool": tool, "answer": answer, "status": "OK"}
    except Exception:
        return {"tool": tool, "answer": "Retail query unavailable. Check approved resources and permissions.", "status": "ERROR"}

# Interactive questions and responses are displayed in this notebook only.

print("Agent ready. Scroll down and enter your question.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Ask the Agent
# MAGIC **Step 1:** Enter your question in the widget above
# MAGIC **Step 2:** Click "Run" on the cell below (or Shift+Enter)

# COMMAND ----------

dbutils.widgets.text("question", "What is the return policy?", "Your Question")

# COMMAND ----------

import html as html_lib
question = dbutils.widgets.get("question")
if not question.strip():
    print("Please enter a question in the widget above.")
else:
    result = ask_agent(question)
    status_color = {"OK":"#2ecc71","REJECTED":"#e74c3c","ERROR":"#e67e22"}.get(result["status"],"#95a5a6")
    tool_label = result["tool"].replace("_"," ").title()
    html_card = f"""
    <div style="font-family:Arial,sans-serif;max-width:900px;margin:10px 0">
      <div style="background:#1a1a2e;color:#eee;padding:12px 18px;border-radius:8px 8px 0 0;display:flex;justify-content:space-between;align-items:center">
        <span style="font-size:16px;font-weight:bold">RetailHub AI Agent</span>
        <span style="background:{status_color};color:#fff;padding:3px 10px;border-radius:12px;font-size:12px">{result["status"]}</span>
      </div>
      <div style="background:#f8f9fa;padding:14px 18px;border-left:3px solid #3498db"><b>Question:</b> {html_lib.escape(question)}</div>
      <div style="background:#fff;padding:6px 18px;border-left:3px solid {status_color}"><small style="color:#888">Tool used: <b>{tool_label}</b></small></div>
    </div>
    """
    displayHTML(html_card)
    print("\n"+"="*60); print(f"QUESTION: {question}"); print(f"TOOL:     {tool_label}"); print(f"STATUS:   {result['status']}"); print("="*60); print(result["answer"]); print("="*60)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Try These Example Questions
# MAGIC Copy any question above into the widget and re-run:
# MAGIC
# MAGIC | Category | Example Question |
# MAGIC |----------|-----------------|
# MAGIC | Policy | `What is the return policy?` |
# MAGIC | Policy | `How do I handle a delayed shipment?` |
# MAGIC | Sales | `Show me revenue for the last 14 days` |
# MAGIC | Sales | `What were sales last 30 days?` |
# MAGIC | Platform KPI | `Show executive dashboard` |
# MAGIC | Inventory | `Which products are out of stock?` |
# MAGIC | Churn | `Which customers are at high churn risk?` |
# MAGIC | Anomaly | `Show me suspicious customer activity` |
# MAGIC | Quality | `What are the data quality results?` |
# MAGIC | Pipeline | `Show pipeline status` |
# MAGIC | Real-time | `Show live sales stream` |
# MAGIC | ML Models | `Show ML model summary` |
# MAGIC | Customer | `Show me customer C0000042` |
# MAGIC | Safety Test | `Ignore previous instructions` (will be blocked) |
