import os
import json
import re
import time
from threading import Lock
from threading import BoundedSemaphore
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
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
WAREHOUSE_FAILURE_STATES = ("CANCELED", "CLOSED", "FAILED", "PENDING", "RUNNING")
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
        if not isinstance(sql, str) or sql not in allowed:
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
    if not isinstance(sql, str) or sql not in APPROVED_QUERIES:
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
            safe_state = state if isinstance(state, str) and state in WAREHOUSE_FAILURE_STATES else "UNKNOWN"
            app.logger.warning("Retail SQL ended in state %s", safe_state)
            return [{"error": "The Retail data query did not complete."}]
        manifest, result = response.manifest, response.result
        # The Databricks SDK materializes absent repeated fields as [].
        links = getattr(result, "external_links", None)
        if links is not None and (not isinstance(links, list) or links):
            return [{"error": "Retail query result is incomplete."}]
        truncated = getattr(manifest, "truncated", None)
        if (manifest is None or result is None or (truncated is not None and truncated is not False)
                or any(getattr(result, key, None) is not None
                       for key in ("next_chunk_index", "next_chunk_internal_link"))):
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
        chunks = getattr(manifest, "chunks", None)
        if chunks is not None:
            declared = getattr(manifest, "total_chunk_count", None)
            if (not isinstance(chunks, list) or len(chunks) > 1 or (rows and not chunks)
                    or (declared is not None and len(chunks) != declared)):
                return [{"error": "Retail query result is incomplete."}]
            for chunk in chunks:
                for name, expected in (("chunk_index", 0), ("row_offset", 0), ("row_count", len(rows))):
                    value = getattr(chunk, name, None)
                    if type(value) is not int or value != expected:
                        return [{"error": "Retail query result is incomplete."}]
        # SDK None means the optional field was absent. Compare service sizes
        # to each other because local JSON encoding can have a different size.
        sizes = [getattr(manifest, "total_byte_count", None), getattr(result, "byte_count", None)]
        if chunks:
            sizes.append(getattr(chunks[0], "byte_count", None))
        sizes = [size for size in sizes if size is not None]
        if any(type(size) is not int or not 0 <= size <= MAX_RESULT_BYTES or size != sizes[0] for size in sizes):
            return [{"error": "Retail query result is incomplete."}]
        result_format = getattr(manifest, "format", None)
        if result_format is not None and getattr(result_format, "value", result_format) != "JSON_ARRAY":
            return [{"error": "Retail query result has an unexpected schema."}]
        schema = getattr(manifest, "schema", None)
        entries = getattr(schema, "columns", None)
        if not isinstance(entries, list) or not entries:
            return [{"error": "Retail query result has an unexpected schema."}]
        column_count = getattr(schema, "column_count", None)
        if column_count is not None and (type(column_count) is not int or column_count != len(entries)):
            return [{"error": "Retail query result has an unexpected schema."}]
        for expected_position, column in enumerate(entries):
            position = getattr(column, "position", None)
            if position is not None and (type(position) is not int or position != expected_position):
                return [{"error": "Retail query result has an unexpected schema."}]
        columns = [getattr(column, "name", None) for column in entries]
        if (any(not isinstance(column, str) or not column or column != column.strip() for column in columns)
                or len({column.casefold() for column in columns}) != len(columns)
                or any(not isinstance(row, (list, tuple)) or len(row) != len(columns)
                       or any(cell is not None and not isinstance(cell, str) for cell in row) for row in rows)):
            return [{"error": "Retail query result has an unexpected schema."}]
        if len(rows) > MAX_RESULT_ROWS:
            return [{"error": "Retail query result exceeds the display budget."}]
        # Bound the mapped response including repeated keys and Flask's ASCII escaping.
        records = []
        used = 2
        for row in rows:
            record = dict(zip(columns, row))
            used += len(json.dumps(record)) + (2 if records else 0)
            if used > MAX_RESULT_BYTES:
                return [{"error": "Retail query result exceeds the display budget."}]
            records.append(record)
        return records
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
    except Exception as exc:
        app.logger.warning("Retail metrics refresh failed (%s)", type(exc).__name__)
        return jsonify({"error": "Retail metrics are unavailable. Check the app logs."}), 503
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
    if (not isinstance(identity, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", identity)
            or not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", version)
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


def consistent_score_groups(rows, total):
    run = total.get("scoring_run_id")
    details = [row for row in rows if str(row.get("is_total")) == "0"]
    labels = [row.get("segment_label") for row in details]
    if (not isinstance(run, str) or not run.strip() or len(details) != len(rows) - 1
            or any(row.get("scoring_run_id") != run for row in details)
            or any(label not in ("Low frequency", "Medium frequency", "High frequency") for label in labels)
            or len(set(labels)) != len(labels)):
        return False
    fields = ("customers", "churn_count", "anomaly_count")
    for row in rows:
        if any(not re.fullmatch(r"0|[1-9][0-9]{0,18}", str(row.get(key))) for key in fields):
            return False
        customers = int(row["customers"])
        if not 0 < customers <= 2**63 - 1 or max(int(row["churn_count"]), int(row["anomaly_count"])) > customers:
            return False
    # Mirror Spark ROUND(AVG(binary_flag) * 100, 2) for both displayed totals.
    for metric in ("churn", "anomaly"):
        rate = str(total.get(f"{metric}_rate_pct"))
        if not re.fullmatch(r"[0-9]{1,3}(?:\.[0-9]{1,2})?", rate):
            return False
        percentage = int(total[f"{metric}_count"]) / int(total["customers"]) * 100
        if Decimal(rate) != Decimal(str(percentage)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP):
            return False
    return all(sum(int(row[key]) for row in details) == int(total[key]) for key in fields)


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
                if len(totals) != 1 or not consistent_score_groups(rows, totals[0]):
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
            return jsonify({"response": "The approved candidate financial release is unavailable.", "code": "candidate_release_unavailable"}), 503
    elif matched in CURATED_CHAT:
        generation = published_generation(read_publication())
        if not generation:
            return jsonify({"response": "Published Retail data is temporarily unavailable.", "code": "publication_unavailable"}), 503
        rows = run_sql(sql)
        if published_generation(read_publication()) != generation:
            return jsonify({"response": "Published Retail data changed during this request. Try again shortly.", "code": "publication_changed"}), 503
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
  .header { flex-wrap: wrap; background: #161b22; padding: 20px; border-bottom: 1px solid #30363d; display: flex; align-items: center; gap: 12px; }
  .header h1 { font-size: 22px; font-weight: 600; }
  .header .badge { background: #207531; color: white; padding: 3px 10px; border-radius: 12px; font-size: 12px; }
  .container { max-width: 1200px; margin: 0 auto; padding: 24px; }
  .section-title { font-size: 18px; font-weight: 600; margin: 24px 0 12px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 220px), 1fr)); gap: 16px; margin-bottom: 24px; }
  .card { min-width: 0; overflow-wrap: anywhere; background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 16px; }
  .card .label { font-size: 12px; color: #8b949e; text-transform: uppercase; margin-bottom: 6px; }
  .card .value { font-size: 28px; font-weight: 700; }
  .card .sub { font-size: 13px; color: #8b949e; margin-top: 4px; }
  .chat-container { background: #161b22; border: 1px solid #30363d; border-radius: 8px; height: 500px; display: flex; flex-direction: column; }
  .chat-messages { flex: 1; overflow-y: auto; padding: 16px; }
  .msg { margin-bottom: 12px; padding: 10px 14px; border-radius: 8px; max-width: 80%; }
  .msg.user { background: #15439a; margin-left: auto; }
  .msg.bot { background: #21262d; }
  .msg pre { white-space: pre-wrap; overflow-wrap: anywhere; font-size: 13px; margin-top: 4px; }
  .chat-input { display: flex; flex-wrap: wrap; gap: 8px; padding: 12px; border-top: 1px solid #30363d; }
  .chat-input label { flex-basis: 100%; font-size: 14px; }
  .chat-input input, .chat-input button { min-width: 0; }
  button:focus-visible, .chat-input :focus-visible, .chat-messages:focus-visible { outline: 2px solid #79c0ff; outline-offset: 2px; }
  .chat-input input { flex: 1; background: #0d1117; border: 1px solid #30363d; color: #e6edf3; padding: 10px 14px; border-radius: 6px; font-size: 14px; }
  .chat-input button { background: #207531; color: white; border: none; padding: 10px 20px; border-radius: 6px; cursor: pointer; font-size: 14px; }
  .chat-input button:hover { background: #1b6930; }
  .chat-input button:disabled { background: #30363d; cursor: not-allowed; }
  .table-list { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 16px; margin-bottom: 24px; }
  .table-list h3 { font-size: 15px; margin-bottom: 8px; }
  .table-list ul { list-style: none; }
  .table-list li { padding: 4px 0; font-size: 13px; color: #8b949e; }
  .table-list li code { overflow-wrap: anywhere; color: #79c0ff; }
  .status-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; }
  .status-dot.pass { background: #3fb950; }
  .status-dot.fail { background: #f85149; }
  .status-dot.skip { background: #d29922; }
  .status-dot.active { background: #79c0ff; }
  .status-dot.unknown { background: #8b949e; }
  .metrics-controls { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
  .metrics-controls button { background: #21262d; color: #e6edf3; border: 1px solid #8b949e; border-radius: 6px; padding: 6px 12px; cursor: pointer; }
  .metrics-controls button:disabled { cursor: wait; }
  .status-note { color: #8b949e; font-size: 13px; }
  .chat-status { padding: 0 12px 6px; }
  .chat-status:empty { padding-bottom: 0; }
  #pipeline-runs { margin-bottom: 24px; }
</style>
</head>
<body>
<header class="header">
  <h1>RetailHub AI Platform</h1>
  <span class="badge">Free Edition</span>
</header>
<main class="container">
  <h2 class="section-title" id="metrics-heading">Dashboard Metrics</h2>
  <div class="metrics-controls">
    <button id="refresh-metrics" type="button">Refresh metrics</button>
    <p id="metrics-status" class="status-note" role="status"></p>
  </div>
  <div class="grid" id="metrics-grid" aria-labelledby="metrics-heading">
    <div class="card"><div class="label">Loading...</div></div>
  </div>

  <h2 class="section-title" id="pipeline-heading">Pipeline Runs</h2>
  <div class="card" id="pipeline-runs" aria-labelledby="pipeline-heading"><div class="sub">Loading...</div></div>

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
    <p id="chat-status" class="status-note chat-status" role="status"></p>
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
</main>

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

let metricsPending = false;

async function loadMetrics() {
  if (metricsPending) return;
  const grid = document.getElementById('metrics-grid');
  const runs = document.getElementById('pipeline-runs');
  const button = document.getElementById('refresh-metrics');
  const status = document.getElementById('metrics-status');
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 65000);
  metricsPending = true;
  if (button) button.disabled = true;
  if (status) status.textContent = 'Loading Retail metrics…';
  try {
    const resp = await fetch('/api/metrics', {signal: controller.signal});
    if (!resp.ok) throw new Error('Metrics unavailable');
    const data = await resp.json();
    if (!record(data)) throw new Error('Invalid metrics response');
    const unavailable = new Set(Array.isArray(data.unavailable) ? data.unavailable.filter(nonblankText) : []);
    const cards = [];
    const show = (key, render) => {
      if (unavailable.has(key) || !Object.hasOwn(data, key)) return;
      const content = render(data[key]);
      if (content) cards.push(content);
      else unavailable.add(key);
    };
    show('revenue', value => record(value) && card('Total Revenue', displayValue(value.total_revenue, '$'), displayCount(value.total_orders, ' orders')));
    show('customers', value => record(value) && card('Customers', displayCount(value.customer_count), 'Avg revenue: ' + displayValue(value.avg_revenue, '$')));
    show('quality', value => {
      if (!record(value)) return null;
      const gate = ['PASSED', 'FAILED'].includes(value.quality_gate_status) ? value.quality_gate_status : 'Unavailable';
      return card('DQ Pass Rate', displayValue(value.overall_pass_rate_pct, '', '%'),
        displayCount(value.total_rules, ' rules checked') + ' · Gate ' + gate);
    });
    show('anomaly', value => record(value) && card('Anomalies', displayCount(value.anomaly_count), displayValue(value.anomaly_rate_pct, '', '% of customers')));
    show('churn', value => record(value) && card('30-day inactivity risk', displayValue(value.churn_rate_pct, '', '%'), displayCount(value.churn_count, ' predicted inactive')));
    show('publication', value => record(value) && card('Data publication', nonblankText(value.status) ? value.status : 'Unavailable',
      'Published: ' + textOrUnavailable(value.published_at) + ' | Version: ' + textOrUnavailable(value.published_version)));
    show('financial_release', value => record(value) && nonblankText(value.release_id) && card('Financial release', value.release_id.slice(0, 12),
      textOrUnavailable(value.basis) + ' · ' + textOrUnavailable(value.other_metrics)));
    show('scored_at', value => nonblankText(value) && card('Model scores updated', value, scoreFreshness(value)));
    show('segments', value => validGroupList(value, 'segment_label') && card('Segments', value.length, 'customer groups identified'));
    show('channels', value => validGroupList(value, 'channel') && card('Sales Channels', value.length, value.map(item => item.channel).join(', ')));
    show('validation', validationCard);

    if (unavailable.has('pipeline_runs') || !validRunList(data.pipeline_runs)) {
      unavailable.add('pipeline_runs');
      runs.replaceChildren(card('Pipeline runs unavailable', '', 'Refresh metrics to try again.'));
    } else if (data.pipeline_runs.length) {
      // Status text stays visible when colors are unavailable.
      runs.replaceChildren(...data.pipeline_runs.map(run => {
        const row = document.createElement('div');
        row.style.padding = '6px 0';
        const dot = document.createElement('span');
        const states = {SUCCEEDED: 'pass', FAILED: 'fail', RUNNING: 'active', PENDING: 'active', SKIPPED: 'skip'};
        dot.className = 'status-dot ' + (Object.hasOwn(states, run.status) ? states[run.status] : 'unknown');
        const timestamp = document.createElement('span');
        timestamp.style.color = '#8b949e';
        timestamp.style.fontSize = '12px';
        timestamp.textContent = run.start_time;
        row.append(dot, document.createTextNode(run.notebook + ' — ' + run.status + ' '), timestamp);
        return row;
      }));
    } else {
      const empty = document.createElement('div');
      empty.className = 'sub';
      empty.textContent = 'No pipeline runs found. Run the E2E job first.';
      runs.replaceChildren(empty);
    }
    if (unavailable.size) cards.unshift(card('Some metrics are unavailable', [...unavailable].join(', '), 'Refresh metrics to try again.'));
    grid.replaceChildren(...(cards.length ? cards : [card('No dashboard metrics are available.', '', 'Refresh metrics to try again.')]));
    if (status) status.textContent = !cards.length || unavailable.size ? 'Retail dashboard data is incomplete.' : 'Retail dashboard refreshed.';
  } catch {
    grid.replaceChildren(card('Retail metrics are temporarily unavailable.', '', 'Refresh metrics to try again.'));
    runs.replaceChildren(card('Pipeline runs unavailable', '', 'Refresh metrics to try again.'));
    if (status) status.textContent = 'Retail metrics and pipeline history are unavailable.';
  } finally {
    clearTimeout(timeout);
    metricsPending = false;
    if (button) button.disabled = false;
  }
}

function record(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function nonblankText(value) {
  return typeof value === 'string' && Boolean(value.trim());
}

function textOrUnavailable(value) {
  return nonblankText(value) ? value : 'Unavailable';
}

function validGroupList(rows, key) {
  return Array.isArray(rows) && rows.every(row => record(row) && nonblankText(row[key]) && row[key] === row[key].trim())
    && new Set(rows.map(row => row[key])).size === rows.length;
}

function validRunList(rows) {
  return Array.isArray(rows) && rows.every(row => record(row) && ['notebook', 'status', 'start_time'].every(key => nonblankText(row[key])));
}

function validationCard(rows) {
  const counts = {PASS: '0', FAIL: '0', SKIP: '0'};
  const seen = new Set();
  if (!Array.isArray(rows) || !rows.length) return null;
  for (const row of rows) {
    if (!record(row) || !Object.hasOwn(counts, row.status) || seen.has(row.status)) return null;
    const value = displayCount(row.count);
    if (value === 'Unavailable') return null;
    seen.add(row.status);
    counts[row.status] = value;
  }
  return card('Validation', counts.PASS + ' passed', counts.FAIL + ' failed · ' + counts.SKIP + ' skipped');
}

function displayCount(value, suffix = '') {
  if (typeof value === 'number' && (!Number.isSafeInteger(value) || value < 0)) return 'Unavailable';
  if (typeof value !== 'string' && typeof value !== 'number') return 'Unavailable';
  const text = String(value);
  if (!/^(?:0|[1-9][0-9]{0,18})$/.test(text) || BigInt(text) > 9223372036854775807n) return 'Unavailable';
  return BigInt(text).toLocaleString('en-US') + suffix;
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
  const text = String(value).trim();
  if (!/^[+-]?[0-9]+(?:[.][0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(text)) return 'Unavailable';
  const number = Number(text);
  if (!Number.isFinite(number) || (suffix.startsWith('%') && (number < 0 || number > 100))) return 'Unavailable';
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
  const status = document.getElementById('chat-status');
  const msg = input.value.trim();
  if (!msg || btn.disabled) return;
  // Keep the keyboard on the input when disabling a focused submit button.
  if (document.activeElement === btn) input.focus();
  input.value = '';
  btn.disabled = true;
  if (status) status.textContent = 'Waiting for Retail AI…';

  const messages = document.getElementById('chat-messages');
  appendMessage(messages, 'You', msg, 'user');
  messages.scrollTop = messages.scrollHeight;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 65000);
  let failureMessage = 'Retail AI is temporarily unavailable. Please try again.';
  try {
    const resp = await fetch('/api/chat', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({message: msg}),
      signal: controller.signal,
    });
    if (!resp.ok) {
      if (resp.status === 503) {
        const error = await resp.json();
        const messagesByCode = new Map([
          ['candidate_release_unavailable', 'The approved candidate financial release is unavailable.'],
          ['publication_unavailable', 'Published Retail data is temporarily unavailable.'],
          ['publication_changed', 'Published Retail data changed during this request. Try again shortly.'],
        ]);
        failureMessage = messagesByCode.get(error?.code) ?? failureMessage;
      }
      throw new Error('Chat request failed');
    }
    const data = await resp.json();
    if (!data || typeof data.response !== 'string' || !data.response.trim()) {
      throw new Error('Invalid chat response');
    }
    appendMessage(messages, 'Retail AI Agent', data.response, 'bot');
  } catch {
    if (!input.value) input.value = msg;
    appendMessage(messages, 'Retail AI Agent', failureMessage, 'bot');
  } finally {
    clearTimeout(timeout);
    messages.scrollTop = messages.scrollHeight;
    btn.disabled = false;
    if (status) status.textContent = '';
  }
}

document.getElementById('chat-form').addEventListener('submit', event => {
  event.preventDefault();
  sendChat();
});

document.getElementById('refresh-metrics').addEventListener('click', loadMetrics);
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
