import os
import json
import re
import time
from threading import Lock
from threading import BoundedSemaphore
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache
from itertools import islice
from flask import Flask, request, jsonify
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 16384
query_slots = BoundedSemaphore(3)
metrics_lock = Lock()
metrics_refresh_lock = Lock()
warehouse_discovery_lock = Lock()
MAX_RESULT_ROWS = 1000
MAX_RESULT_BYTES = 2_000_000
metrics_cache = {"value": None, "expires": 0.0}
w = WorkspaceClient()

CATALOG = os.environ.get("RETAIL_CATALOG", "workspace")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("RETAIL_CATALOG must be a valid unquoted identifier")

# Separately approved opt-in. The original App remains the default. A missing
# or invalid candidate release never falls back to legacy financial measures.
CANDIDATE_CATALOG = os.environ.get("RETAIL_MONEY_CANDIDATE_CATALOG")
if CANDIDATE_CATALOG is not None:
    if not re.fullmatch(r"retail_demo_candidate_[a-z][a-z0-9_]{0,31}", CANDIDATE_CATALOG):
        raise ValueError("Invalid isolated Retail money candidate catalog")
    import sys
    from pathlib import Path
    candidate_source = Path(__file__).resolve().parents[2] / "RetailAI_EndToEnd_Lakehouse"
    if candidate_source.is_dir():
        sys.path.insert(0, str(candidate_source))
    from retail_candidate_consumers import (
        FINANCIAL_LABEL, MONEY_CHAT, assert_sql_release_current,
        money_queries, resolve_sql_release,
    )


def _candidate_context():
    resolution = resolve_sql_release(_execute_sql, CANDIDATE_CATALOG, "money")
    queries = money_queries(resolution)
    allowed = frozenset(sql for group in queries.values() for sql in group.values())
    def execute(sql):
        if sql not in allowed:
            return [{"error": "Candidate query is not approved."}]
        return _execute_sql(sql)
    return {"resolution": resolution, "queries": queries, "execute": execute,
            "finish": lambda: assert_sql_release_current(_execute_sql, resolution)}


def validated_warehouse_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value.strip()):
        raise ValueError("Invalid Retail SQL warehouse binding.")
    return value.strip()


@lru_cache(maxsize=1)
def _resolve_warehouse_id():
    configured = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if configured is not None:
        return validated_warehouse_id(configured)
    warehouses = list(islice(w.warehouses.list(), 2))
    if len(warehouses) != 1:
        raise RuntimeError("Configure DATABRICKS_WAREHOUSE_ID for the Retail app.")
    return validated_warehouse_id(warehouses[0].id)


def warehouse_id():
    # lru_cache alone permits simultaneous cold-cache calls.
    with warehouse_discovery_lock:
        return _resolve_warehouse_id()


def run_sql(sql):
    """Execute a predefined read-only SQL statement and return named rows."""
    if sql not in APPROVED_QUERIES:
        return [{"error": "Query is not approved."}]
    return _execute_sql(sql)


def _execute_sql(sql):
    """Private bounded transport, called only by reviewed query constructors."""
    if not query_slots.acquire(timeout=5):
        return [{"error": "Retail query capacity is busy. Try again."}]
    try:
        response = w.statement_execution.execute_statement(
            warehouse_id=warehouse_id(),
            statement=sql,
            catalog=CATALOG,
            row_limit=MAX_RESULT_ROWS,
            byte_limit=MAX_RESULT_BYTES,
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
        )
        state = getattr(response.status.state, "value", response.status.state)
        if state != "SUCCEEDED":
            app.logger.warning("Retail SQL ended in state %s", state)
            return [{"error": "The Retail data query did not complete."}]
        manifest, result = response.manifest, response.result
        truncated = getattr(manifest, "truncated", None)
        if (manifest is None or result is None or (truncated is not None and truncated is not False)
                or any(getattr(result, key, None) is not None
                       for key in ("next_chunk_index", "next_chunk_internal_link", "external_links"))):
            return [{"error": "Retail query result is incomplete."}]
        rows = getattr(result, "data_array", None)
        if rows is None:
            rows = []
        if not isinstance(rows, list):
            return [{"error": "Retail query result has an unexpected schema."}]
        counts = ((manifest, "total_chunk_count", (1,) if rows else (0, 1)),
                  (manifest, "total_row_count", (len(rows),)), (result, "row_count", (len(rows),)),
                  (result, "row_offset", (0,)), (result, "chunk_index", (0,)))
        for source, key, expected in counts:
            value = getattr(source, key, None)
            if value is not None and (type(value) is not int or value not in expected):
                return [{"error": "Retail query result is incomplete."}]
        columns = [column.name for column in manifest.schema.columns]
        if (any(not isinstance(column, str) or not column.strip() for column in columns)
                or len({column.casefold() for column in columns}) != len(columns)
                or any(not isinstance(row, (list, tuple)) or len(row) != len(columns)
                       or any(cell is not None and not isinstance(cell, str) for cell in row) for row in rows)):
            return [{"error": "Retail query result has an unexpected schema."}]
        if len(rows) > MAX_RESULT_ROWS or len(json.dumps(rows, ensure_ascii=False).encode("utf-8")) > MAX_RESULT_BYTES:
            return [{"error": "Retail query result exceeds the display budget."}]
        return [dict(zip(columns, row)) for row in rows]
    except Exception as exc:
        app.logger.warning("Retail data query failed (%s)", type(exc).__name__)
        return [{"error": "Retail data is unavailable. Check the app logs."}]
    finally:
        query_slots.release()


# ---------- Dashboard Metrics ----------

@app.after_request
def security_headers(response):
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "same-origin"
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route("/healthz")
def health():
    return jsonify({"status": "ok"})


@app.route("/api/metrics")
def metrics():
    if globals().get("CANDIDATE_CATALOG") is not None:
        # Candidate responses are not cached across publication changes. The
        # native query/metadata cost must be measured before enabling this mode.
        if not metrics_refresh_lock.acquire(timeout=5):
            return jsonify({"error": "Retail metrics refresh is in progress. Retry shortly."}), 503
        try:
            return collect_metrics(_candidate_context())
        except Exception as exc:
            app.logger.warning("Candidate financial release unavailable (%s)", type(exc).__name__)
            return jsonify({"error": "The approved candidate financial release is unavailable."}), 503
        finally:
            metrics_refresh_lock.release()
    with metrics_lock:
        if metrics_cache["value"] is not None and time.monotonic() < metrics_cache["expires"]:
            return jsonify(metrics_cache["value"])
    # One refresh per app process. Concurrent misses must not enqueue another
    # set of warehouse queries while the first refresh is still running.
    if not metrics_refresh_lock.acquire(timeout=5):
        return jsonify({"error": "Retail metrics refresh is in progress. Retry shortly."}), 503
    try:
        with metrics_lock:
            if metrics_cache["value"] is not None and time.monotonic() < metrics_cache["expires"]:
                return jsonify(metrics_cache["value"])
        return collect_metrics()
    finally:
        metrics_refresh_lock.release()


# Keep scored populations separate from the named customer leaderboard.
# Class and segment output cardinalities follow the reviewed model contract.
SCORE_INVENTORY = f"""
    WITH publication AS (
        SELECT publication_id
        FROM (
            SELECT *, COUNT(*) OVER () AS receipts
            FROM {CATALOG}.retail_monitoring.curation_publication
            WHERE dataset_group = 'retail_silver_gold'
        ) AS marker
        WHERE receipts = 1
            AND status = 'PUBLISHED' AND publication_id IS NOT NULL AND trim(publication_id) <> ''
            AND published_version = candidate_version AND trim(published_version) <> ''
            AND published_at <= current_timestamp()
    ), scores AS (SELECT * FROM {CATALOG}.retail_ml.churn_predictions), population AS (
        SELECT COUNT(*) AS size, SUM(churn_predicted) AS churn_count
        FROM scores CROSS JOIN publication
        HAVING COUNT(*) > 0 AND COUNT(*) = COUNT(DISTINCT customer_id)
           AND COUNT(DISTINCT scoring_run_id) = 1
           AND COUNT(DISTINCT scored_at) = 1
           AND COUNT(DISTINCT model_run_id) = 1
           AND COUNT(DISTINCT feature_cutoff) = 1
           AND COUNT_IF(customer_id IS NULL OR trim(customer_id) = ''
               OR scoring_run_id IS NULL OR trim(scoring_run_id) = ''
               OR NOT (scoring_publication_id <=> publication_id)
               OR model_run_id IS NULL OR trim(model_run_id) = ''
               OR feature_cutoff IS NULL OR feature_cutoff > CAST(scored_at AS DATE)
               OR scored_at IS NULL OR scored_at < current_timestamp() - INTERVAL 48 HOURS
               OR scored_at > current_timestamp()
               OR segment_label IS NULL OR segment_label NOT IN ('Low frequency','Medium frequency','High frequency')
               OR churn_probability IS NULL OR churn_probability NOT BETWEEN 0 AND 1
               OR NOT (churn_predicted <=> CASE WHEN churn_probability >= 0.5 THEN 1 ELSE 0 END)
               OR anomaly_score_raw IS NULL OR isnan(anomaly_score_raw)
               OR abs(anomaly_score_raw) = CAST('Infinity' AS DOUBLE)
               OR NOT (is_anomaly <=> CASE WHEN anomaly_score_raw > 0 THEN 1 ELSE 0 END)) = 0
    )
"""


METRIC_QUERIES = {
        "revenue": f"""
            SELECT ROUND(SUM(total_revenue), 2) AS total_revenue,
                   SUM(total_orders) AS total_orders,
                   ROUND(SUM(total_revenue) / NULLIF(SUM(total_orders), 0), 2) AS avg_order_value
            FROM {CATALOG}.retail_gold.daily_sales_summary
        """,
        "customers": f"""
            SELECT COUNT(*) AS customer_count,
                   ROUND(AVG(total_revenue), 2) AS avg_revenue,
                   ROUND(SUM(total_revenue) / NULLIF(SUM(total_orders), 0), 2) AS avg_aov,
                   SUM(total_orders) AS total_orders
            FROM {CATALOG}.retail_gold.customer_kpis
        """,
        "quality": f"""
            SELECT overall_pass_rate_pct, total_rules, total_passed, total_failed,
                   total_errors, quality_gate_status
            FROM (
                SELECT *, COUNT(*) OVER () AS receipt_count
                FROM {CATALOG}.retail_gold.data_quality_kpi
            ) AS receipt
            WHERE receipt_count = 1 AND evaluation_run_id RLIKE r'[^\\s]'
              AND quality_gate_status IN ('PASSED', 'FAILED')
              AND (quality_gate_status <> 'PASSED' OR total_errors = 0)
              AND evaluated_at BETWEEN current_timestamp() - INTERVAL 48 HOURS AND current_timestamp()
              AND total_rules > 0 AND total_passed >= 0 AND total_failed >= 0 AND total_errors >= 0
              AND total_passed + total_failed + total_errors = total_rules
              AND overall_pass_rate_pct = ROUND(total_passed * 100.0 / NULLIF(total_rules, 0), 1)
        """,
        "scores": f"""{SCORE_INVENTORY}
            SELECT scoring_run_id, segment_label, GROUPING(segment_label) AS is_total,
                   COUNT(*) AS customers, MAX(scored_at) AS scored_at, SUM(is_anomaly) AS anomaly_count,
                   ROUND(AVG(is_anomaly)*100,2) AS anomaly_rate_pct,
                   SUM(churn_predicted) AS churn_count, ROUND(AVG(churn_predicted)*100,2) AS churn_rate_pct
            FROM scores CROSS JOIN population
            GROUP BY GROUPING SETS ((scoring_run_id,segment_label),(scoring_run_id))
            ORDER BY customers DESC
        """,
        "publication": f"""
            SELECT publication_id, status, published_version, candidate_version, started_at, published_at
            FROM {CATALOG}.retail_monitoring.curation_publication
            WHERE dataset_group = 'retail_silver_gold' LIMIT 2
        """,
        "pipeline_runs": f"""
            SELECT notebook, status, start_time, end_time
            FROM {CATALOG}.retail_monitoring.pipeline_runs
            ORDER BY start_time DESC LIMIT 5
        """,
        "validation": f"""
            SELECT status, COUNT(*) AS count
            FROM {CATALOG}.retail_monitoring.validation_results_latest
            GROUP BY status
        """,
        "channels": f"""
            SELECT channel, ROUND(SUM(total_revenue), 2) AS revenue, SUM(total_orders) AS orders
            FROM {CATALOG}.retail_gold.daily_sales_summary
            GROUP BY channel
            ORDER BY revenue DESC
        """,
    }


CURATED_METRICS = {"revenue", "customers", "quality", "channels"}
CURATED_CHAT = {"total_revenue", "revenue", "customers", "quality", "pass_rate", "products", "stores"}


def read_publication():
    rows = run_sql(METRIC_QUERIES["publication"])
    if len(rows) != 1 or "error" in rows[0]:
        return None
    row = rows[0]
    if (not row.get("publication_id")
            or row.get("status") not in {"TRANSFORMING", "VERIFYING", "PUBLISHED"}):
        return None
    return row


def published_generation(publication):
    if not publication or publication.get("status") != "PUBLISHED":
        return None
    identity = publication.get("publication_id")
    version = publication.get("published_version")
    stamp = publication.get("published_at")
    if (not isinstance(identity, str) or not identity or identity != identity.strip()
            or not isinstance(version, str) or not version or version != version.strip()
            or publication.get("candidate_version") != version
            or not isinstance(stamp, str)
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})?", stamp)):
        return None
    try:
        committed = datetime.fromisoformat(stamp)
        if committed.tzinfo is None:
            committed = committed.replace(tzinfo=timezone.utc)
        if committed > datetime.now(timezone.utc):
            return None
    except (ValueError, OverflowError):
        return None
    return identity, version, stamp


def collect_metrics(candidate=None):
    before = read_publication()
    generation = published_generation(before)
    financial_queries = candidate["queries"]["metrics"] if candidate is not None else {}
    queries = {name: sql for name, sql in METRIC_QUERIES.items()
               if name != "publication" and name not in financial_queries
               and (generation or name not in CURATED_METRICS)}
    queries.update(financial_queries)
    def execute(sql):
        return candidate["execute"](sql) if sql in financial_queries.values() else run_sql(sql)
    single_row_metrics = {"revenue", "customers", "quality"}
    result = {}
    unavailable = []
    with ThreadPoolExecutor(max_workers=3) as executor:
        for name, rows in zip(queries, executor.map(execute, queries.values())):
            if rows and "error" in rows[0]:
                unavailable.extend(["churn","segments","anomaly"] if name=="scores" else [name])
            elif name == "pipeline_runs" and rows == []:
                # A successful empty history is distinct from an unavailable
                # query. Scalar metrics still require a usable returned row.
                result[name] = []
            elif name=="scores":
                totals = [row for row in rows if str(row.get("is_total"))=="1"]
                if len(totals)!=1:
                    unavailable.extend(["churn","segments","anomaly"])
                    continue
                total = totals[0]
                result["scoring_run_id"] = total["scoring_run_id"]
                result["scored_at"] = total.get("scored_at")
                result["churn"] = {"churn_count":total["churn_count"],"churn_rate_pct":total["churn_rate_pct"],"total_customers":total["customers"]}
                result["anomaly"] = {"anomaly_count":total["anomaly_count"],"anomaly_rate_pct":total["anomaly_rate_pct"],"total_scored":total["customers"]}
                result["segments"] = [{"segment_label":r["segment_label"],"count":r["customers"]} for r in rows if str(r["is_total"])=="0"]
            elif rows and (name not in single_row_metrics or any(value is not None for value in rows[0].values())):
                if name in single_row_metrics and len(rows) != 1:
                    unavailable.append(name)
                    continue
                result[name] = rows[0] if name in single_row_metrics else rows
            else:
                unavailable.append(name)

    after = read_publication() if generation else before
    if after is not None:
        result["publication"] = after
    else:
        unavailable.append("publication")
    if not generation or published_generation(after) != generation:
        if "scoring_run_id" in result:
            for name in ("scoring_run_id", "scored_at", "churn", "segments", "anomaly"):
                result.pop(name, None)
            unavailable.extend(["churn", "segments", "anomaly"])
        legacy_curated = CURATED_METRICS - set(financial_queries)
        for name in legacy_curated:
            result.pop(name, None)
        unavailable.extend(name for name in sorted(legacy_curated) if name not in unavailable)
    if candidate is not None:
        try:
            candidate["finish"]()
            result["financial_release"] = {
                "release_id": candidate["resolution"]["head"]["release_id"],
                "epoch": candidate["resolution"]["head"]["epoch"],
                "basis": FINANCIAL_LABEL,
                "other_metrics": "Separate existing operational/model publication",
            }
        except Exception:
            for name in financial_queries:
                result.pop(name, None)
                if name not in unavailable:
                    unavailable.append(name)
    if not result:
        return jsonify({"error": "Retail metrics are unavailable. Check the app logs."}), 503
    if unavailable:
        result["unavailable"] = unavailable
    elif candidate is None:
        # Only complete responses are cached. All requests share the app service identity.
        with metrics_lock:
            metrics_cache["value"] = result
            metrics_cache["expires"] = time.monotonic() + 15
    return jsonify(result)


# ---------- Chat Agent ----------

ROUTING = {
    "revenue": r"(?:net )?(?:revenue|sales)(?: by channel)?|channel (?:revenue|sales)",
    "quality": r"(?:data )?quality(?: rules?| results?| failures?)?|dq(?: rules?| results?)?",
    "anomaly": r"(?:anomal(?:y|ies)|outliers?)(?: results?| detection)?|fraud alerts?",
    "status": r"(?:pipeline )?(?:run )?status|(?:recent )?(?:pipeline )?runs",
    "validation": r"(?:runtime )?validation(?: results?| checks?| failures?)?",
    "streaming": r"(?:help with )?(?:real[- ]?time )?stream(?:ing)?(?: metrics?| status)?",
    "products": r"(?:top (?:10 )?)?products?|product performance",
    "stores": r"(?:top (?:10 )?)?stores?|store performance",
}


QUERIES = {
    "total_revenue": METRIC_QUERIES["revenue"],
    "revenue": f"""
        SELECT channel,
               ROUND(SUM(total_revenue), 2) AS revenue,
               SUM(total_orders) AS orders,
               ROUND(SUM(total_revenue) / NULLIF(SUM(total_orders), 0), 2) AS aov
        FROM {CATALOG}.retail_gold.daily_sales_summary
        GROUP BY channel ORDER BY revenue DESC
    """,
    "customers": f"""
        SELECT full_name, customer_segment, total_revenue, total_orders, avg_order_value
        FROM {CATALOG}.retail_gold.customer_kpis
        ORDER BY total_revenue DESC LIMIT 10
    """,
    "pass_rate": METRIC_QUERIES["quality"],
    "quality": f"""
        SELECT rule_id, dataset, severity, status, failed_records, failure_pct
        FROM {CATALOG}.retail_quality.quality_results
        WHERE status != 'PASS' ORDER BY severity, failure_pct DESC LIMIT 10
    """,
    "anomaly": f"""{SCORE_INVENTORY}
        SELECT COUNT(CASE WHEN is_anomaly = 1 THEN 1 END) AS total_anomalies,
               ROUND(AVG(CASE WHEN is_anomaly = 1 THEN anomaly_score_raw END), 4) AS avg_score
        FROM scores CROSS JOIN population HAVING COUNT(*) > 0
    """,
    "churn": f"""{SCORE_INVENTORY}
        SELECT churn_predicted, COUNT(*) AS count,
               ROUND(AVG(churn_probability), 4) AS avg_probability,
               ROUND(100.0D * MAX(churn_count) / MAX(size), 2) AS predicted_churn_rate_pct
        FROM scores CROSS JOIN population
        GROUP BY churn_predicted ORDER BY churn_predicted DESC LIMIT 2
    """,
    "segment": f"""{SCORE_INVENTORY}
        SELECT segment_label, COUNT(*) AS count
        FROM scores CROSS JOIN population
        GROUP BY segment_label ORDER BY count DESC, segment_label LIMIT 3
    """,
    "status": METRIC_QUERIES["pipeline_runs"],
    "validation": f"""
        SELECT check_name, category, status, actual_value, expected_value
        FROM {CATALOG}.retail_monitoring.validation_results_latest
        WHERE status != 'PASS' ORDER BY category, check_name LIMIT 15
    """,
    "streaming": f"""
        SELECT stream_name, microbatch_id, input_rows, processing_ms, status
        FROM {CATALOG}.retail_monitoring.streaming_metrics
        ORDER BY batch_finished_at DESC,microbatch_id DESC LIMIT 10
    """,
    "products": f"""
        SELECT product_name, total_revenue AS net_revenue, approved_refunds AS refunds, avg_review_rating AS rating_avg
        FROM {CATALOG}.retail_gold.product_kpis
        ORDER BY net_revenue DESC LIMIT 10
    """,
    "stores": f"""
        SELECT store_name, total_revenue, total_orders
        FROM {CATALOG}.retail_gold.store_performance
        ORDER BY total_revenue DESC LIMIT 10
    """,
}

# Only these complete static statements may reach the service principal.
APPROVED_QUERIES = frozenset(METRIC_QUERIES.values()) | frozenset(QUERIES.values())

AGENT_DESCRIPTIONS = {
    "total_revenue": "Total net revenue and order metrics",
    "revenue": "Net revenue and sales by channel",
    "customers": "Customer Insights",
    "quality": "Data Quality Agent",
    "pass_rate": "Data quality pass rate",
    "anomaly": "Anomaly Detection Agent",
    "churn": "Predicted churn (overall rate, counts and mean probabilities by predicted class)",
    "segment": "Customer Segmentation Agent",
    "status": "Pipeline Status Agent",
    "validation": "Runtime Validation Agent",
    "streaming": "Streaming Metrics Agent",
    "products": "Product Performance Agent",
    "stores": "Store Performance Agent",
}


def chat_route(message):
    """Reserve model, customer and monetary questions before keyword routing."""
    topic = " ".join(message.split()).rstrip("?.!")
    topic = re.sub(r"^(?:show(?: me)?|what(?: is| are|'s)|give me|display) ", "", topic)
    topic = re.sub(r"^(?:the|our) ", "", topic)
    if re.search(r"\b(?:gross|profits?|profitable)\b", topic):
        return None
    if re.fullmatch(r"(?:(?:customer|client) )?(?:segments?|segmentation|clusters?|groups?)(?: distribution| counts?)?", topic):
        return "segment"
    if re.fullmatch(r"(?:(?:customer|client) )?(?:predicted )?(?:(?:customer|client) )?"
                    r"(?:churn|attrition)(?: rate(?: and class counts)?| predictions?(?: and rates)?| counts?)?", topic):
        return "churn"
    if re.search(r"\b(?:churn\w*|attrition|retention|leaving|segment\w*|clusters?|groups?)\b", topic):
        return None
    # Only explicit leaderboard and KPI requests may read named customer rows.
    if re.fullmatch(r"(?:top (?:10 )?(?:customers|clients)(?: by (?:net )?(?:revenue|sales))?|"
                    r"(?:customer|client) kpis?(?: and top customers)?|customers|clients)", topic):
        return "customers"
    if re.search(r"\b(?:customers?|clients?)\b", topic):
        return None
    if re.fullmatch(r"(?:total (?:net )?(?:revenue|sales)|average order value|aov)", topic):
        return "total_revenue"
    if re.fullmatch(r"(?:(?:data )?quality(?: results and)? |dq )?pass rate", topic):
        return "pass_rate"
    if re.search(r"\b(?:products?|stores?)\b", topic) and re.search(r"\b(?:sales|revenue)\b", topic):
        match = re.fullmatch(r"(?:(?:top (?:10 )?)?(products|stores) by (?:net )?(?:revenue|sales)|"
                             r"(?:net )?(?:revenue|sales) by (product|store))", topic)
        return (match[1] or match[2] + "s") if match else None
    for agent, pattern in ROUTING.items():
        if re.fullmatch(pattern, topic):
            return agent
    return None


@app.route("/api/chat", methods=["POST"])
def chat():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or not isinstance(data.get("message"), str):
        return jsonify({"response": "Please provide a text message."}), 400
    if len(data["message"]) > 2000:
        return jsonify({"response": "Please keep your message under 2,000 characters."}), 400
    user_query = data["message"].strip().lower()
    if not user_query:
        return jsonify({"response": "Please ask a question about your retail data."}), 400

    # Help
    if user_query.rstrip("?.!") in {"help", "what can you do", "capabilities", "show capabilities"}:
        return jsonify({
            "response": "I can answer questions about:\n"
                       "• Revenue and sales by channel\n"
                       "• Customer KPIs and top customers\n"
                       "• Data quality results and pass rate\n"
                       "• Anomaly detection results\n"
                       "• Predicted churn rate and class counts\n"
                       "• Customer segmentation\n"
                       "• Pipeline run status\n"
                       "• Runtime validation results\n"
                       "• Real-time streaming metrics\n"
                       "• Product performance\n"
                       "• Store performance\n"
                       "\nTry: 'What is total revenue?' or 'Show me anomalies' or 'Pipeline status'"
        })

    matched = chat_route(user_query)
    if not matched:
        return jsonify({
            "response": "I couldn't route your query to a specific agent. Try asking about revenue, customers, quality, anomalies, churn, segments, pipeline status, validation, streaming, products, or stores."
        })

    sql = QUERIES.get(matched)
    if not sql:
        return jsonify({"response": f"Agent '{matched}' has no query defined."})

    # Reuse the already reviewed candidate dashboard aggregate for totals.
    money_query = CANDIDATE_CATALOG is not None and (matched == "total_revenue" or matched in MONEY_CHAT)
    if money_query:
        try:
            candidate = _candidate_context()
            group, key = ("metrics", "revenue") if matched == "total_revenue" else ("chat", matched)
            rows = candidate["execute"](candidate["queries"][group][key])
            candidate["finish"]()
        except Exception as exc:
            app.logger.warning("Candidate chat release unavailable (%s)", type(exc).__name__)
            return jsonify({"response": "The approved candidate financial release is unavailable."}), 503
    elif matched in CURATED_CHAT:
        generation = published_generation(read_publication())
        if not generation:
            return jsonify({"response": "Published Retail data is temporarily unavailable."}), 503
        rows = run_sql(sql)
        if published_generation(read_publication()) != generation:
            return jsonify({"response": "Published Retail data changed during this request. Try again shortly."}), 503
    else:
        rows = run_sql(sql)
    if matched == "total_revenue" and not (rows and "error" in rows[0]):
        if len(rows) != 1 or rows[0].get("total_revenue") is None:
            return jsonify({"response": "The published revenue total is unavailable."})
    if matched == "pass_rate" and not rows:
        return jsonify({"response": "A single recent, reconciled quality result is unavailable."})
    if not rows and matched in {"segment", "churn", "anomaly"}:
        return jsonify({"response": "A complete, recent customer scoring population is unavailable."})
    if not rows:
        return jsonify({"response": "No rows matched this report. Check the corresponding pipeline or validation results."})

    if rows and "error" in rows[0]:
        return jsonify({"response": f"Query error: {rows[0]['error']}"}), 503

    # Format response
    agent_name = AGENT_DESCRIPTIONS.get(matched, matched)
    response_lines = [f"**{agent_name}**"]
    if money_query:
        response_lines.append(FINANCIAL_LABEL + "; release " + candidate["resolution"]["head"]["release_id"])
    if not rows:
        response_lines.append("No results found.")
    else:
        cols = list(rows[0].keys())
        response_lines.append("| " + " | ".join(cols) + " |")
        response_lines.append("| " + " | ".join(["---"] * len(cols)) + " |")
        for row in rows[:15]:
            vals = []
            for c in cols:
                v = row.get(c)
                if v is not None:
                    vals.append(str(v))
                else:
                    vals.append("")
            response_lines.append("| " + " | ".join(vals) + " |")
    return jsonify({"response": "\n".join(response_lines)})


# ---------- HTML Frontend ----------

HTML = '''
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Retail AI Platform</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; background: #0d1117; color: #e6edf3; }
  .header { background: #161b22; padding: 20px; border-bottom: 1px solid #30363d; display: flex; align-items: center; gap: 12px; }
  .header h1 { font-size: 22px; font-weight: 600; }
  .header .badge { background: #238636; color: white; padding: 3px 10px; border-radius: 12px; font-size: 12px; }
  .container { max-width: 1200px; margin: 0 auto; padding: 24px; }
  .section-title { font-size: 18px; font-weight: 600; margin: 24px 0 12px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(220px, 1fr)); gap: 16px; margin-bottom: 24px; }
  .card { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 16px; }
  .card .label { font-size: 12px; color: #8b949e; text-transform: uppercase; margin-bottom: 6px; }
  .card .value { font-size: 28px; font-weight: 700; }
  .card .sub { font-size: 13px; color: #8b949e; margin-top: 4px; }
  .chat-container { background: #161b22; border: 1px solid #30363d; border-radius: 8px; height: 500px; display: flex; flex-direction: column; }
  .chat-messages { flex: 1; overflow-y: auto; padding: 16px; }
  .msg { margin-bottom: 12px; padding: 10px 14px; border-radius: 8px; max-width: 80%; }
  .msg.user { background: #1f6feb; margin-left: auto; }
  .msg.bot { background: #21262d; }
  .msg pre { white-space: pre-wrap; overflow-wrap: anywhere; font-size: 13px; margin-top: 4px; }
  .chat-input { display: flex; flex-wrap: wrap; gap: 8px; padding: 12px; border-top: 1px solid #30363d; }
  .chat-input label { flex-basis: 100%; font-size: 14px; }
  .chat-input input, .chat-input button { min-width: 0; }
  .chat-input :focus-visible, .chat-messages:focus-visible { outline: 2px solid #79c0ff; outline-offset: 2px; }
  .chat-input input { flex: 1; background: #0d1117; border: 1px solid #30363d; color: #e6edf3; padding: 10px 14px; border-radius: 6px; font-size: 14px; }
  .chat-input button { background: #238636; color: white; border: none; padding: 10px 20px; border-radius: 6px; cursor: pointer; font-size: 14px; }
  .chat-input button:hover { background: #2ea043; }
  .chat-input button:disabled { background: #30363d; cursor: not-allowed; }
  .table-list { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 16px; margin-bottom: 24px; }
  .table-list h3 { font-size: 15px; margin-bottom: 8px; }
  .table-list ul { list-style: none; }
  .table-list li { padding: 4px 0; font-size: 13px; color: #8b949e; }
  .table-list li code { color: #79c0ff; }
  .status-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; }
  .status-dot.pass { background: #3fb950; }
  .status-dot.fail { background: #f85149; }
  .status-dot.skip { background: #d29922; }
</style>
</head>
<body>
<div class="header">
  <h1>RetailHub AI Platform</h1>
  <span class="badge">Free Edition</span>
</div>
<div class="container">
  <h2 class="section-title">Dashboard Metrics</h2>
  <div class="grid" id="metrics-grid">
    <div class="card"><div class="label">Loading...</div></div>
  </div>

  <h2 class="section-title">Pipeline Runs</h2>
  <div class="card" id="pipeline-runs"><div class="sub">Loading...</div></div>

  <h2 class="section-title">Ask the Retail AI Agent</h2>
  <div class="chat-container">
    <div class="chat-messages" id="chat-messages" role="log" aria-label="Retail AI conversation" aria-relevant="additions" tabindex="0">
      <div class="msg bot">
        <strong>Retail AI Agent</strong>
        <pre>Ask me about revenue, customers, data quality, anomalies, churn, segments, pipeline status, validation, streaming, products, or stores.</pre>
      </div>
    </div>
    <form class="chat-input" id="chat-form">
      <label for="chat-input">Your question</label>
      <input type="text" id="chat-input" maxlength="2000" required />
      <button id="chat-btn" type="submit">Send</button>
    </form>
  </div>

  <h2 class="section-title">Available Tables</h2>
  <div class="table-list">
    <h3>Unity Catalog Tables</h3>
    <ul>
      <li><code>workspace.retail_gold.daily_sales_summary</code> — Revenue by day and channel</li>
      <li><code>workspace.retail_gold.customer_kpis</code> — Per-customer KPIs</li>
      <li><code>workspace.retail_gold.data_quality_kpi</code> — DQ pass rate</li>
      <li><code>workspace.retail_gold.product_kpis</code> — Product performance</li>
      <li><code>workspace.retail_gold.store_performance</code> — Store performance</li>
      <li><code>workspace.retail_ml.churn_predictions</code> — Churn, segmentation and anomaly scores</li>
      <li><code>workspace.retail_quality.quality_results</code> — DQ check results</li>
      <li><code>workspace.retail_monitoring.curation_publication</code> — Published curation receipt</li>
      <li><code>workspace.retail_monitoring.pipeline_runs</code> — Pipeline audit</li>
      <li><code>workspace.retail_monitoring.validation_results_latest</code> — Validation checks</li>
      <li><code>workspace.retail_monitoring.streaming_metrics</code> — Streaming health</li>
    </ul>
  </div>
</div>

<script>
function scoreFreshness(value, now = Date.now()) {
  // Databricks timestamps without an offset use the SQL warehouse UTC setting.
  const timestamp = String(value).replace(' ', 'T');
  const utc = /(?:Z|[+-][0-9][0-9]:[0-9][0-9])$/i.test(timestamp) ? timestamp : timestamp + 'Z';
  const date = utc.match(/^([0-9]{4}-[0-9]{2}-[0-9]{2})T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:[.][0-9]{1,9})?(?:Z|[+-][0-9]{2}:[0-9]{2})$/i);
  if (!date || new Date(date[1]).toJSON()?.slice(0, 10) !== date[1]) return 'Freshness unavailable';
  const parsed = Date.parse(utc);
  if (!Number.isFinite(parsed) || parsed > now) return 'Freshness unavailable';
  return now - parsed > 48 * 60 * 60 * 1000 ? 'Stale: more than 48 hours old' : 'Updated within 48 hours';
}

async function loadMetrics() {
  try {
    const resp = await fetch('/api/metrics');
    if (!resp.ok) throw new Error('Metrics unavailable');
    const data = await resp.json();
    if (!data || typeof data !== 'object' || Array.isArray(data)) throw new Error('Invalid metrics response');
    const grid = document.getElementById('metrics-grid');
    grid.replaceChildren();
    if (data.unavailable?.length) {
      grid.append(card('Some metrics are unavailable', data.unavailable.join(', '), 'Try again or check app logs.'));
    }

    if (data.revenue) {
      grid.append(card('Total Revenue', displayValue(data.revenue.total_revenue, '$'), displayValue(data.revenue.total_orders, '', ' orders')));
    }
    if (data.customers) {
      grid.append(card('Customers', displayValue(data.customers.customer_count), 'Avg revenue: ' + displayValue(data.customers.avg_revenue, '$')));
    }
    if (data.quality) {
      const gate = ['PASSED', 'FAILED'].includes(data.quality.quality_gate_status)
        ? data.quality.quality_gate_status : 'Unavailable';
      grid.append(card('DQ Pass Rate', displayValue(data.quality.overall_pass_rate_pct, '', '%'),
        displayValue(data.quality.total_rules, '', ' rules checked') + ' · Gate ' + gate));
    }
    if (data.anomaly) {
      grid.append(card('Anomalies', displayValue(data.anomaly.anomaly_count), displayValue(data.anomaly.anomaly_rate_pct, '', '% of customers')));
    }
    if (data.churn) {
      grid.append(card('30-day inactivity risk', displayValue(data.churn.churn_rate_pct, '', '%'), displayValue(data.churn.churn_count, '', ' predicted inactive')));
    }
    if (data.publication) {
      const p = data.publication;
      grid.append(card('Data publication', p.status ?? 'Unavailable',
        'Published: ' + (p.published_at ?? 'Unavailable') + ' | Version: ' + (p.published_version ?? 'Unavailable')));
    }
    if (data.financial_release) {
      const financial = data.financial_release;
      grid.append(card('Financial release', String(financial.release_id ?? '').slice(0, 12),
        String(financial.basis ?? '') + ' · ' + String(financial.other_metrics ?? '')));
    }
    if (data.scored_at) {
      grid.append(card('Model scores updated', data.scored_at, scoreFreshness(data.scored_at)));
    }
    if (data.segments) {
      grid.append(card('Segments', (data.segments.length || 0), 'customer groups identified'));
    }
    if (data.channels) {
      grid.append(card('Sales Channels', (data.channels.length || 0), data.channels.map(c => c.channel).join(', ')));
    }
    if (data.validation) {
      const passed = data.validation.find(v => v.status === 'PASS')?.count || 0;
      const failed = data.validation.find(v => v.status === 'FAIL')?.count || 0;
      const skipped = data.validation.find(v => v.status === 'SKIP')?.count || 0;
      grid.append(card('Validation', passed + ' passed', failed + ' failed · ' + skipped + ' skipped'));
    }

    const runs = document.getElementById('pipeline-runs');
    runs.replaceChildren();
    if (data.unavailable?.includes('pipeline_runs') || !Array.isArray(data.pipeline_runs)) {
      runs.append(card('Pipeline runs unavailable', '', 'Retry or check app logs.'));
    } else if (data.pipeline_runs.length) {
      for (const run of data.pipeline_runs) {
        const row = document.createElement('div');
        row.style.padding = '6px 0';
        const dot = document.createElement('span');
        dot.className = 'status-dot ' + (run.status === 'SUCCEEDED' ? 'pass' : run.status === 'FAILED' ? 'fail' : 'skip');
        const timestamp = document.createElement('span');
        timestamp.style.color = '#8b949e';
        timestamp.style.fontSize = '12px';
        timestamp.textContent = run.start_time || '';
        row.append(dot, document.createTextNode(String(run.notebook ?? '') + ' — ' + String(run.status ?? '') + ' '), timestamp);
        runs.append(row);
      }
    } else {
      const empty = document.createElement('div');
      empty.className = 'sub';
      empty.textContent = 'No pipeline runs found. Run the E2E job first.';
      runs.append(empty);
    }
  } catch (e) {
    const grid = document.getElementById('metrics-grid');
    grid.replaceChildren(card('Retail metrics are temporarily unavailable.', '', 'Retry or check app logs.'));
    const runs = document.getElementById('pipeline-runs');
    runs.replaceChildren(card('Pipeline runs unavailable', '', 'Retry or check app logs.'));
  }
}

function displayMoney(value) {
  // Statement Execution returns DECIMAL as strings. Integer cents stay BigInt;
  // converting authoritative money through Number would discard large cents.
  if (value == null || typeof value === 'boolean') return 'Unavailable';
  if (typeof value === 'number' && (!Number.isFinite(value) || Math.abs(value) > 90071992547409)) return 'Unavailable';
  const text = String(value).trim();
  if (text.length > 100) return 'Unavailable';
  const match = text.match(/^([+-]?)([0-9]+)(?:[.]([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/);
  if (!match) return 'Unavailable';
  const exponent = Number(match[4] || '0'); // exponent is a bounded integer
  if (!Number.isInteger(exponent) || Math.abs(exponent) > 100) return 'Unavailable';
  const fraction = match[3] || '';
  const digits = match[2] + fraction;
  const end = digits.length - fraction.length + exponent + 2;
  let cents = end <= 0 ? 0n : BigInt(digits.slice(0, end).padEnd(end, '0'));
  if (end >= 0 && end < digits.length && digits[end] >= '5') cents += 1n;
  if (cents > 9999999999999999999999n) return 'Unavailable';
  const whole = (cents / 100n).toString().replace(/[0-9](?=(?:[0-9]{3})+$)/g, '$&,');
  const remainder = (cents % 100n).toString().padStart(2, '0').replace(/0+$/, '');
  return '$' + (match[1] === '-' && cents !== 0n ? '-' : '') + whole + (remainder ? '.' + remainder : '');
}

function displayValue(value, prefix = '', suffix = '') {
  if (!['number', 'string'].includes(typeof value) || (typeof value === 'string' && !value.trim())) return 'Unavailable';
  if (prefix === '$') {
    const money = displayMoney(value);
    return money === 'Unavailable' ? money : money + suffix;
  }
  const number = Number(value);
  if (!Number.isFinite(number)) return 'Unavailable';
  return prefix + number.toLocaleString('en-US', {maximumFractionDigits: 2}) + suffix;
}

function card(label, value, sub) {
  const container = document.createElement('div');
  container.className = 'card';
  for (const [className, text] of [['label', label], ['value', value], ['sub', sub]]) {
    const element = document.createElement('div');
    element.className = className;
    element.textContent = String(text ?? '');
    container.append(element);
  }
  return container;
}

function appendMessage(messages, sender, text, className) {
  const message = document.createElement('div');
  message.className = 'msg ' + className;
  const heading = document.createElement('strong');
  heading.textContent = sender;
  const body = document.createElement('pre');
  body.textContent = String(text ?? '');
  message.append(heading, body);
  messages.append(message);
}

async function sendChat() {
  const input = document.getElementById('chat-input');
  const btn = document.getElementById('chat-btn');
  const msg = input.value.trim();
  if (!msg || btn.disabled) return;
  input.value = '';
  btn.disabled = true;

  const messages = document.getElementById('chat-messages');
  appendMessage(messages, 'You', msg, 'user');
  messages.scrollTop = messages.scrollHeight;

  try {
    const resp = await fetch('/api/chat', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({message: msg})
    });
    if (!resp.ok) throw new Error('Chat request failed');
    const data = await resp.json();
    if (!data || typeof data.response !== 'string' || !data.response.trim()) {
      throw new Error('Invalid chat response');
    }
    appendMessage(messages, 'Retail AI Agent', data.response, 'bot');
  } catch(e) {
    appendMessage(messages, 'Retail AI Agent', 'Retail AI is temporarily unavailable. Please try again.', 'bot');
  }
  finally {
    messages.scrollTop = messages.scrollHeight;
    btn.disabled = false;
  }
}

document.getElementById('chat-form').addEventListener('submit', event => {
  event.preventDefault();
  sendChat();
});

loadMetrics();
</script>
</body>
</html>
'''


@app.route("/")
def index():
    return HTML.replace("<code>workspace.", f"<code>{CATALOG}.")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
