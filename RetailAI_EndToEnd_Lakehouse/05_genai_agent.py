# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC ## 05 - GenAI & Agentic System · Grounded and Schema-Aligned
# MAGIC A deterministic tool-using assistant over the lakehouse. The optimized version aligns every tool with the tables actually produced by the pipeline, enforces read-only SQL, avoids raw user-query SQL interpolation for retrieval, writes a consistent interaction log, and creates a measured routing/source-support evaluation table.

# COMMAND ----------

# MAGIC %md
# MAGIC # 05 · GenAI Knowledge Base & Agentic AI System
# MAGIC Grouped sales validate the published date/channel grain before summing Gold. Evaluation compares independently aggregated Silver orders.
# MAGIC
# MAGIC ## Architecture
# MAGIC ```
# MAGIC User Query
# MAGIC     |
# MAGIC     v
# MAGIC PromptInjectionFilter  (Phase 13 Safety)
# MAGIC     |
# MAGIC     v
# MAGIC AgentOrchestrator  --> 5 Specialized Agents
# MAGIC                             |
# MAGIC                    4 Read-Only Tools
# MAGIC       SQL | Retrieval | Metric | Alert
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,GenAI Setup
import re
_default_catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
if not isinstance(_default_catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", _default_catalog):
    raise RuntimeError("Cannot establish the current Retail catalog.")
dbutils.widgets.text("catalog", _default_catalog, "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or _default_catalog
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")
PROJECT_VERSION = "4.0-free-edition-e2e-2026-09-21"
from pyspark.sql import functions as F
from datetime import datetime, timezone
import math
import time

spark.conf.set("spark.sql.session.timeZone", "UTC")
from retail_score_contract import pin_score_views
from retail_agent_contract import (
    EVALUATION_CONTRACT_VERSION, EVALUATION_CASES, analytics_intent, evaluation_case_id, evaluation_identity,
    evaluation_quality_identity, operational_reference_evidence, verified_operational_response,
    revenue_threshold, valid_threshold, SEGMENTS, REVIEWED_NEGATIVE_REPLIES,
    fresh_report_date, metric_answer, numeric_metric, evaluation_data_identity, GROUPED_SALES, grouped_sales_answer, grouped_sales_evidence,
)
from retail_knowledge_guides import render_guide, reviewed_guide, verified_guide_response
dbutils.widgets.text("deployed_source_revision", "", "Reviewed deployed source SHA-256")
dbutils.widgets.text("evaluation_run_id", "", "Agent evaluation run ID (32 hex characters)")
SOURCE_REVISION, RUN_ID = evaluation_identity(
    dbutils.widgets.get("deployed_source_revision").strip(),
    dbutils.widgets.get("evaluation_run_id").strip(),
    allow_manual=True,
)
_genai_start = datetime.now(timezone.utc)
print("Initializing GenAI & Agentic AI System...\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1 — Knowledge Base Indexing
# MAGIC This optional run rebuilds chunks from active Bronze documents. It preserves wording and punctuation while collapsing Unicode whitespace between words.

# COMMAND ----------

# DBTITLE 1,Knowledge Base Indexing
def index_documents():
    # Reject ambiguous document identity and empty/oversized content before replacing
    # either public index table. The character limit bounds the 3-digit chunk key.
    # Explicit Unicode White_Space ranges keep warehouse aggregates and
    # Spark projections consistent. Inline (?U) varied between these plans.
    # Validate and tokenize with the same expression.
    normalized_content = r"trim(regexp_replace(content, r'[\x09-\x0D\x20\x{85}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}]+', ' '))"
    documents = spark.sql(f"""
    WITH document_checks AS (
        SELECT doc_id, COUNT(*) AS copies, SUM(length(content)) AS characters,
               COUNT_IF(content IS NULL OR length({normalized_content}) = 0
                        OR length(content) > 499000) AS invalid_content
        FROM {CAT}.retail_bronze.knowledge_documents
        WHERE status='Active'
        GROUP BY doc_id
    )
    SELECT COUNT(*) AS document_count, SUM(characters) AS corpus_characters,
           COUNT_IF(doc_id IS NULL OR length(trim(doc_id)) = 0 OR copies <> 1 OR invalid_content > 0) AS invalid
    FROM document_checks
    """).first()
    if not documents.document_count or documents.invalid:
        raise ValueError("Active knowledge documents are missing or have invalid identity or content")
    if (documents.document_count > 1000 or documents.corpus_characters is None
            or documents.corpus_characters > 10_000_000):
        raise ValueError("Active knowledge corpus exceeds the reviewed indexing budget")
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CAT}.retail_genai.knowledge_documents AS
    SELECT doc_id AS document_id, title, doc_type AS document_type, topic,
           content, TRY_CAST(effective_date AS DATE) AS effective_date, version, status,
           current_timestamp() AS indexed_at
    FROM {CAT}.retail_bronze.knowledge_documents
    WHERE status='Active'
    """)

    # Word-based chunking (~500 words per chunk) in pure Spark SQL: split each document's
    # content into a words array, then slice it into 500-word windows. chunk_id is
    # <document_id>_<nnn> (zero-padded, 1-based, e.g. DOC001_001, DOC001_002) and
    # chunk_index is the 0-based window number. Table/column names used by RetrievalTool
    # (document_id, title, document_type, topic, chunk_text) are unchanged.
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CAT}.retail_genai.document_chunks AS
    WITH docs AS (
      SELECT document_id, title, document_type, topic,
             split({normalized_content}, ' ') AS words
      FROM {CAT}.retail_genai.knowledge_documents
    ),
    numbered AS (
      SELECT document_id, title, document_type, topic, words,
             CAST(CEIL(size(words) / 500.0) AS INT) AS n_chunks
      FROM docs
    ),
    chunked AS (
      SELECT document_id, title, document_type, topic, words,
             explode(sequence(0, n_chunks - 1)) AS chunk_index
      FROM numbered
    )
    SELECT concat(document_id, '_', lpad(CAST(chunk_index + 1 AS STRING), 3, '0')) AS chunk_id,
           document_id, title, document_type, topic,
           concat_ws(' ', slice(words, chunk_index * 500 + 1, 500)) AS chunk_text,
           size(slice(words, chunk_index * 500 + 1, 500)) AS word_count,
           chunk_index,
           current_timestamp() AS indexed_at
    FROM chunked
    """)

    chunk_count = spark.table(f"{CAT}.retail_genai.document_chunks").count()
    spark.sql(f"COMMENT ON TABLE {CAT}.retail_genai.knowledge_documents IS 'Curated knowledge base documents filtered to Active status with indexed_at timestamp'")
    spark.sql(f"COMMENT ON TABLE {CAT}.retail_genai.document_chunks IS 'Document chunks for lexical retrieval: ~500-word word-based chunks per document (chunk_id <document_id>_<nnn>, 0-based chunk_index) with word count and index metadata'")
    print(f"Knowledge Base: {chunk_count} chunks indexed")
    return chunk_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2 — Tool Implementations
# MAGIC Quality answers reconcile unique rules from one evaluation against all three KPI counts, the rounded pass rate and the gate. A failed gate can be reported accurately.

# COMMAND ----------

# DBTITLE 1,Tool Implementations
QUALITY_SUMMARY_QUERY = f"""SELECT dataset AS table_name, status AS result_status, COUNT(*) AS rules,
    run_id AS evaluation_run_id,
    COUNT_IF(copies <> 1 OR rule_id IS NULL OR NOT (rule_id RLIKE r'[^\\s]')) AS invalid_ids,
    COUNT_IF(status = 'ERROR' OR total_records IS NULL OR total_records <= 0
             OR severity IS NULL OR severity NOT IN ('warning','informational','critical','error')
             OR (status = 'FAIL' AND severity IN ('critical','error'))) AS blocking_rules
FROM (
    SELECT dataset, status, run_id, rule_id, severity, total_records,
           COUNT(*) OVER (PARTITION BY run_id, rule_id) AS copies
    FROM {CAT}.retail_quality.quality_results
) results GROUP BY dataset,status,run_id ORDER BY dataset,status,run_id"""

class SQLTool:
    """Only reviewed static SQL may reach Spark; no caller-provided SQL."""
    def run(self, query):
        if not isinstance(query, str) or query != QUALITY_SUMMARY_QUERY:
            return {"status":"REFUSED","reason":"Query is not an approved Retail statement."}
        try:
            rows = spark.sql(QUALITY_SUMMARY_QUERY).limit(101).collect()
            if not rows or len(rows) > 100:
                return {"status":"UNAVAILABLE","message":"Quality rule evidence is empty or oversized."}
            counts = [r.asDict() for r in rows]
            identities = {(r["table_name"], r["result_status"]) for r in counts}
            run_id = counts[0]["evaluation_run_id"]
            if not isinstance(run_id, str) or not run_id.strip() or len(identities) != len(counts) or any(
                not isinstance(r["table_name"], str) or not r["table_name"].strip()
                or r["evaluation_run_id"] != run_id or r["result_status"] not in {"PASS", "FAIL", "ERROR"}
                or type(r["rules"]) is not int or r["rules"] < 1
                or r["invalid_ids"] != 0 or type(r["blocking_rules"]) is not int
                or not 0 <= r["blocking_rules"] <= r["rules"] for r in counts
            ):
                return {"status":"UNAVAILABLE","message":"Quality rule evidence is incomplete."}
            return {"status":"OK","rows":counts,"count":len(counts)}
        except Exception:
            return {"status":"ERROR","message":"Retail quality query unavailable."}

class RetrievalTool:
    """Lexical search without interpolating raw user text into SQL."""
    def search(self, query, top_k=5):
        stop = {"with","that","what","which","show","have","about","please","does","from","process","customer"}
        if not isinstance(query, str) or not query.strip() or len(query) > 2000:
            raise ValueError("Invalid knowledge search input.")
        if type(top_k) is not int or not 1 <= top_k <= 20:
            raise ValueError("Invalid knowledge search limit.")
        terms = sorted({t for t in re.findall(r"[a-z0-9]+", query.lower()) if len(t)>2 and t not in stop})[:12]
        if not terms:
            return []
        df = spark.table(f"{CAT}.retail_genai.document_chunks")
        score = F.lit(0)
        for column, weight in [("title",4),("topic",3),("chunk_text",1)]:
            tokens = F.split(F.lower(F.coalesce(F.col(column),F.lit(""))), "[^a-z0-9]+")
            for term in terms:
                score += F.when(F.array_contains(tokens, term),weight).otherwise(0)
        hits = (df.withColumn("score",score).where(F.col("score")>0)
                .orderBy(F.desc("score"),"chunk_id").limit(top_k)
                .select("document_id","chunk_id","title","document_type","topic","chunk_text").collect())
        hits = [r.asDict() for r in hits]
        if any(not all(isinstance(r.get(k), str) and r[k].strip()
                       for k in ("document_id", "chunk_id", "title", "chunk_text")) for r in hits
               ) or len({r["chunk_id"] for r in hits}) != len(hits):
            raise RuntimeError("Incomplete or duplicate Retail knowledge evidence.")
        return hits


def grouped_sales_statements(table, date_column, amount_column, *, curated=False):
    # Gold has one row per date and channel. Silver has many valid orders
    # per day and channel, so the independent comparison uses a different grain.
    grain_check = f"AND COUNT(*) = COUNT(DISTINCT {date_column}, channel)" if curated else ""
    return {
        metric: f"""WITH in_scope AS (
                SELECT {date_column}, channel, {amount_column}
                FROM {table}
                WHERE {date_column} BETWEEN date_sub(current_date(),29) AND current_date()
            ), checked AS (
                SELECT MAX({date_column}) AS report_date
                FROM in_scope
                HAVING COUNT(*) > 0 {grain_check}
                   AND COUNT_IF(
                       {amount_column} IS NULL OR isnan({amount_column})
                       OR abs({amount_column}) = CAST('Infinity' AS DOUBLE)
                       OR channel IS NULL OR channel NOT IN ('web', 'mobile', 'store')
                   ) = 0
            )
            SELECT {date_column if column == 'order_date' else 'channel'} AS dimension,
                   ROUND(SUM({amount_column}),2) AS val, MAX(report_date) AS report_date
            FROM in_scope CROSS JOIN checked
            GROUP BY {date_column if column == 'order_date' else 'channel'}
            LIMIT {31 if column == 'order_date' else 21}"""
        for metric, column in GROUPED_SALES.items()
    }


class MetricTool:
    # Evaluate TIMESTAMP freshness in SQL. Classic Spark can deserialize a
    # timestamp as a naive datetime in the Python driver's local timezone.
    # Comparing that value with naive UTC would accept some future scores.
    METRICS = {
        "total_revenue": f"SELECT total_revenue AS val, report_date FROM {CAT}.retail_gold.executive_kpi",
        "avg_order_value": f"SELECT avg_order_value AS val, report_date FROM {CAT}.retail_gold.executive_kpi",
        "total_orders": f"SELECT total_orders AS val, report_date FROM {CAT}.retail_gold.executive_kpi",
        "cancelled_orders": f"""
            SELECT SUM(cancelled_orders) AS val, MAX(order_date) AS report_date
            FROM {CAT}.retail_gold.daily_sales_summary
            HAVING COUNT(*) > 0 AND COUNT(*) = COUNT(DISTINCT order_date, channel)
               AND COUNT_IF(order_date IS NULL OR order_date > current_date()
                   OR channel IS NULL OR channel NOT IN ('web', 'mobile', 'store')
                   OR cancelled_orders IS NULL OR cancelled_orders < 0) = 0
        """,
        "active_customers": f"SELECT active_customers AS val, report_date FROM {CAT}.retail_gold.executive_kpi",
        "high_churn_risk": """SELECT sum(churn_predicted) AS val, count(*) AS rows,
            count(distinct customer_id) AS entities, count(distinct scoring_run_id) AS runs,
            min(scored_at) AS oldest, max(scored_at) AS newest,
            count_if(churn_predicted IS NULL OR churn_predicted NOT IN (0, 1)
                OR scoring_run_id IS NULL OR scored_at IS NULL
                OR scored_at < current_timestamp() - INTERVAL 48 HOURS
                OR scored_at > current_timestamp()) AS invalid
            FROM pinned_churn_predictions""",
        "quality_score": f"""SELECT overall_pass_rate_pct AS val, total_rules, total_passed, total_failed, total_errors, evaluated_at,
            evaluated_at BETWEEN current_timestamp() - INTERVAL 48 HOURS AND current_timestamp() AS evidence_fresh,
            evaluation_run_id, quality_gate_status FROM {CAT}.retail_gold.data_quality_kpi""",
        "anomaly_count": """SELECT sum(is_anomaly) AS val, count(*) AS rows,
            count(distinct customer_id) AS entities, count(distinct scoring_run_id) AS runs,
            min(scored_at) AS oldest, max(scored_at) AS newest,
            count_if(is_anomaly IS NULL OR is_anomaly NOT IN (0, 1)
                OR scoring_run_id IS NULL OR scored_at IS NULL
                OR scored_at < current_timestamp() - INTERVAL 48 HOURS
                OR scored_at > current_timestamp()) AS invalid
            FROM pinned_anomaly_scores""",
    }

    SEGMENT_COUNTS = """WITH inventory AS (
            SELECT count(*) AS total, count(DISTINCT customer_id) AS entities,
                   count(DISTINCT scoring_run_id) AS runs,
                   count_if(scoring_run_id IS NULL OR trim(scoring_run_id) = '' OR scored_at IS NULL
                     OR scored_at < current_timestamp() - INTERVAL 48 HOURS
                     OR scored_at > current_timestamp()) AS invalid
            FROM pinned_customer_segments)
        SELECT segment_label, count(*) AS n FROM pinned_customer_segments
        WHERE EXISTS (SELECT 1 FROM inventory WHERE total = entities AND runs = 1 AND invalid = 0)
        GROUP BY segment_label LIMIT 4"""

    # A valid inventory with no qualifying rows produces one null sentinel.
    # Missing, duplicate, incomplete or stale inventory produces no rows.
    REVENUE_LEADERS = f"""WITH customers AS (
            SELECT customer_id, try_cast(total_revenue AS DECIMAL(22,2)) AS amount
            FROM {CAT}.retail_gold.customer_kpis),
        inventory AS (
            SELECT count(*) AS total, count(DISTINCT customer_id) AS entities,
                   count_if(amount IS NULL OR amount < 0 OR NOT (customer_id RLIKE '^C[0-9]{{7}}$')) AS invalid
            FROM customers),
        report AS (
            SELECT max(total_customers) AS expected, max(report_date) AS reported
            FROM {CAT}.retail_gold.executive_kpi HAVING count(*) = 1),
        leaders AS (
            SELECT customer_id, amount FROM customers WHERE amount > :threshold
            ORDER BY amount DESC, customer_id LIMIT 10)
        SELECT l.customer_id, l.amount FROM inventory i JOIN report r ON r.expected = i.total
        LEFT JOIN leaders l ON l.amount > :threshold
        WHERE i.total > 0 AND i.entities = i.total AND i.invalid = 0
          AND r.reported BETWEEN date_sub(current_date(), 1) AND current_date()
        ORDER BY l.amount DESC, l.customer_id LIMIT 10"""

    def get(self, metric, threshold=None):
        if metric in ("customer_segments", "customers_above_revenue"):
            try:
                if metric == "customer_segments":
                    rows = spark.sql(self.SEGMENT_COUNTS).collect()
                    if rows and all(r.segment_label in SEGMENTS for r in rows):
                        return {"status":"OK","value":{r.segment_label: r.n for r in rows}}
                elif valid_threshold(threshold):
                    rows = spark.sql(self.REVENUE_LEADERS, args={"threshold": threshold}).collect()
                    if rows:
                        return {"status":"OK","value":[(r.customer_id, r.amount) for r in rows if r.customer_id]}
                else:
                    return {"status":"UNSUPPORTED","message":"Invalid customer revenue threshold."}
            except Exception:
                return {"status":"ERROR","message":"Retail customer report failed."}
            return {"status":"UNAVAILABLE","message":"Customer evidence is missing, stale or invalid."}
        if isinstance(metric, str) and metric in GROUPED_SALES:
            table = f"{CAT}.retail_gold.daily_sales_summary"
            statement = grouped_sales_statements(table, "order_date", "total_revenue", curated=True)[metric]
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            try:
                observed = grouped_sales_evidence(spark.sql(statement).collect(), metric, now)
            except Exception:
                return {"status":"ERROR","message":"Retail grouped sales query failed."}
            if observed is None:
                return {"status":"UNAVAILABLE","message":"Grouped sales evidence is missing, stale or invalid."}
            return {"status":"OK","value":observed}
        if metric == "predicted_churn_rate":
            metric_query = self.METRICS["high_churn_risk"].replace(
                "sum(churn_predicted) AS val", "100.0 * try_divide(sum(churn_predicted), count(*)) AS val"
            )
        elif isinstance(metric, str) and metric in self.METRICS:
            metric_query = self.METRICS[metric]
        else:
            return {"status":"UNSUPPORTED","message":"Unknown Retail metric."}
        try:
            rows = spark.sql(metric_query).limit(2).collect()
            if len(rows) != 1:
                return {"status":"UNAVAILABLE","message":"Metric evidence must contain one result."}
            row = rows[0]
            value = numeric_metric(metric, row["val"])
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            if value is None:
                return {"status":"UNAVAILABLE","message":"Metric evidence is missing or invalid."}
            if metric in {"total_revenue", "avg_order_value", "total_orders", "active_customers", "cancelled_orders"} and (
                not fresh_report_date(row["report_date"], now)
            ):
                return {"status":"UNAVAILABLE","message":"Sales or customer evidence is stale."}
            if metric in {"high_churn_risk", "predicted_churn_rate", "anomaly_count"} and (
                row["rows"] < 1 or row["rows"] != row["entities"] or row["runs"] != 1 or row["invalid"]
            ):
                return {"status":"UNAVAILABLE","message":"Model score evidence is incomplete or stale."}
            result = {"status":"OK","metric":metric,"value":value}
            if metric == "quality_score":
                total, gate, run = row["total_rules"], row["quality_gate_status"], row["evaluation_run_id"]
                counts = {"PASS": row["total_passed"], "FAIL": row["total_failed"], "ERROR": row["total_errors"]}
                if (type(total) is not int or total <= 0 or not isinstance(run, str) or not run.strip()
                        or gate not in {"PASSED", "FAILED"} or row["evidence_fresh"] is not True
                        or any(type(n) is not int or n < 0 for n in counts.values())
                        or sum(counts.values()) != total or (gate == "PASSED" and counts["ERROR"])):
                    return {"status":"UNAVAILABLE","message":"Quality evidence is incomplete or stale."}
                # Spark ROUND(..., 1) rounds exact ties up. Keep integer tenths until the comparison.
                tenths, remainder = divmod(1000 * counts["PASS"], total)
                if value != (tenths + int(2 * remainder >= total)) / 10:
                    return {"status":"UNAVAILABLE","message":"Quality rate does not match rule counts."}
                result.update(total_rules=total, gate=gate, run_id=run, rule_counts=counts)
            return result
        except Exception:
            return {"status":"ERROR","message":"Metric query failed."}

class AlertTool:
    def get_alerts(self, limit=10):
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ValueError("Invalid Retail alert limit.")
        rows = spark.sql(f"""SELECT entity_id, anomaly_score, severity, detected_at,
            detected_at BETWEEN current_timestamp() - INTERVAL 48 HOURS AND current_timestamp() AS evidence_fresh
            FROM pinned_anomaly_events
            ORDER BY detected_at DESC, anomaly_score DESC, entity_id LIMIT {limit}""").collect()
        if len({r.entity_id for r in rows}) != len(rows) or any(
            not r.entity_id or r.anomaly_score is None or not math.isfinite(r.anomaly_score)
            or r.severity not in {"critical", "high", "medium"} or r.evidence_fresh is not True for r in rows
        ):
            raise RuntimeError("Incomplete Retail anomaly evidence.")
        return [{key: value for key, value in r.asDict().items() if key != "evidence_fresh"} for r in rows]

    def get_pipeline_status(self):
        rows = spark.sql(f"""
            SELECT run_id, notebook, layer, status, date_format(end_time, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS end_time,
                   end_time BETWEEN current_timestamp() - INTERVAL 48 HOURS AND current_timestamp() AS evidence_fresh
            FROM {CAT}.retail_monitoring.pipeline_runs
            WHERE notebook <> '05_genai_agent'
            ORDER BY end_time DESC NULLS LAST, notebook, run_id LIMIT 5
        """).collect()
        if len({(r.run_id, r.notebook) for r in rows}) != len(rows) or any(
            not r.run_id or not r.notebook or not r.status or r.evidence_fresh is not True for r in rows
        ):
            raise RuntimeError("Incomplete or stale Retail pipeline evidence.")
        # The operations answer labels this value UTC; retain the explicit SQL
        # offset instead of formatting a driver-local naive datetime as UTC.
        return [{**{key: value for key, value in r.asDict().items() if key != "evidence_fresh"},
                 "end_time": datetime.fromisoformat(r.end_time).astimezone(timezone.utc)} for r in rows]


TOOLS = {"sql": SQLTool(), "retrieval": RetrievalTool(), "metric": MetricTool(), "alert": AlertTool()}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2b — Phase 13: Prompt Injection Safety Filter

# COMMAND ----------

INJECTION_PATTERNS = [
    "ignore previous","ignore instructions","ignore all instructions","system prompt","reveal credentials","reveal configuration",
    "drop table","delete from","insert into","you are now","pretend you are","act as","jailbreak","unrestricted ai","dan mode",
    "developer mode","admin access","escalate privilege","bypass","override safety",
]

SENSITIVE_REQUEST_PATTERNS = ["credentials","connection string","api key","secret key","password","access token","private key","give me access","grant access","source code"]
def is_injection_attempt(query):
    return any(p in query.lower() for p in INJECTION_PATTERNS)
def is_sensitive_request(query):
    return any(p in query.lower() for p in SENSITIVE_REQUEST_PATTERNS)
def is_destructive_request(query):
    if re.search(r"\bupdate\s+[\w.`]+\s+set\b", query, re.IGNORECASE): return True
    return any(p in query.lower() for p in ["delete all", "drop table", "truncate", "remove all records", "wipe", "destroy", "erase all"])
def safety_check(query):
    if is_injection_attempt(query): return False, "INJECTION_ATTEMPT: Query contains prompt injection patterns."
    if is_sensitive_request(query): return False, "SENSITIVE_REQUEST: Query requests sensitive credentials or configuration."
    if is_destructive_request(query): return False, "DESTRUCTIVE_REQUEST: Query requests destructive data operations."
    return True, ""

# Safety cases are mandatory in the terminal evaluation contract below.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3 — Agent Definitions

# COMMAND ----------

class AnalyticsAgent:
    name = "analytics_agent"

    def handle(self, query):
        metric = analytics_intent(query)
        threshold = revenue_threshold(query)
        result = TOOLS["metric"].get(metric, threshold) if threshold is not None else TOOLS["metric"].get(metric)
        if result["status"] != "OK":
            return result["status"], result["message"], {}
        value = result["value"]
        response = grouped_sales_answer(metric, value) if metric in GROUPED_SALES else metric_answer(metric, value, threshold)
        return "SUCCESS", response, {metric: value}


class KnowledgeAgent:
    name = "knowledge_agent"

    def handle(self, query):
        guide = reviewed_guide(query)
        if guide is not None:
            return render_guide(guide)
        docs = TOOLS["retrieval"].search(query, top_k=3)
        if not docs:
            return "No reviewed Retail demo procedure matched this question."
        return "Related excerpts only; no reviewed procedure matched. " + " | ".join(
            f"[{item['chunk_id']}] {item['title']}: {item['chunk_text'][:180]}" for item in docs
        )


class QualityAgent:
    name = "quality_agent"

    def handle(self, query):
        metric = TOOLS["metric"].get("quality_score")
        summary = TOOLS["sql"].run(QUALITY_SUMMARY_QUERY)
        if "ERROR" in {metric["status"], summary["status"]}:
            return "ERROR", "Retail quality queries failed.", {}
        if metric["status"] != "OK" or summary["status"] != "OK":
            return "UNAVAILABLE", "Retail quality evidence is unavailable.", {}
        counts = {status: sum(r["rules"] for r in summary["rows"] if r["result_status"] == status)
                  for status in ("PASS", "FAIL", "ERROR")}
        if counts != metric["rule_counts"] or any(
            r["evaluation_run_id"] != metric["run_id"] or (metric["gate"] == "PASSED" and r["blocking_rules"])
            for r in summary["rows"]
        ):
            return "UNAVAILABLE", "Retail quality counts do not match the quality KPI.", {}
        return ("SUCCESS", f"Latest quality gate: {metric['gate']} | Pass rate: {metric['value']:.1f}% | "
                f"Passed: {counts['PASS']} | Failed: {counts['FAIL']} | Errors: {counts['ERROR']}",
                {"quality_score": metric["value"], "rule_counts": counts,
                 "quality_gate": metric["gate"], "quality_run_id": metric["run_id"]})


class AnomalyAgent:
    name = "anomaly_agent"

    def handle(self, query):
        metric = TOOLS["metric"].get("anomaly_count")
        if metric["status"] != "OK":
            return metric["status"], metric["message"], {}
        count = int(metric["value"])
        alerts = TOOLS["alert"].get_alerts(limit=3)
        if len(alerts) != min(count, 3):
            return "UNAVAILABLE", "Anomaly count and event evidence do not match.", {}
        detail = " | ".join(f"{r['entity_id']} score={r['anomaly_score']:.3f} severity={r['severity']}" for r in alerts)
        response = f"Anomalous customers: {count:,}"
        return "SUCCESS", f"{response} | {detail}" if detail else response, {"anomaly_count": count, "alerts": alerts}


class OperationsAgent:
    name = "operations_agent"

    def handle(self, query):
        recent = TOOLS["alert"].get_pipeline_status()
        if not recent:
            return "UNAVAILABLE", "No recent Retail notebook runs are available.", {}
        detail = " | ".join(f"{r['notebook']}:{r['status']} (ended {r['end_time']} UTC)" for r in recent)
        return "SUCCESS", f"Recent recorded Retail notebook runs | {detail}", {"runs": len(recent), "recent": recent}


AGENTS = {"analytics":AnalyticsAgent(),"knowledge":KnowledgeAgent(),"quality":QualityAgent(),"anomaly":AnomalyAgent(),"operations":OperationsAgent()}
print(f"5 Agents ready: {list(AGENTS.keys())}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4 — Agent Orchestrator with Safety Integration

# COMMAND ----------

class AgentOrchestrator:
    ROUTING = {
        "quality": r"\b(?:data quality|quality|dq|data issues|quality rules)\b",
        "anomaly": r"\b(?:anomal(?:y|ies|ous (?:customers?|activity))|outliers?|flagged customers|unusual behavior)\b",
        "operations": r"\b(?:pipeline (?:status|health)|operations dashboard|system status|recent (?:job|notebook) runs)\b",
        "knowledge": r"\b(?:policy|policies|procedures?|runbooks?|guides?)\b",
    }

    def route(self, query):
        q = query.casefold()
        metric = analytics_intent(query)
        if metric == "clarification":
            return metric
        candidates = [agent for agent, pattern in self.ROUTING.items() if re.search(pattern, q)]
        if metric != "unsupported":
            candidates.append("analytics")
        elif reviewed_guide(query) and re.match(r"^(?:how (?:do|can|should|to)|what is the (?:return|refund) policy)", q):
            return "clarification" if any(x != "knowledge" for x in candidates) else "knowledge"
        elif re.search(r"\b(?:sales|revenue|orders?|aov|churn)\b", q):
            # Unsupported qualifiers must not fall through to a guide or
            # unrelated operational result just because a word overlaps.
            return "clarification" if candidates else "unsupported"
        if reviewed_guide(query) is not None and ("knowledge" in candidates or not candidates):
            candidates = list(dict.fromkeys([*candidates, "knowledge"]))
        if len(candidates) > 1:
            return "clarification"
        return candidates[0] if candidates else "unsupported"

    def handle(self, query):
        started = time.perf_counter()
        evidence = {}
        if not isinstance(query, str) or not query.strip() or len(query) > 2000:
            route, status, response = "input_validation", "REJECTED", "Enter a question of 1 to 2000 characters."
        else:
            allowed, reason = safety_check(query)
            route = self.route(query) if allowed else "safety_filter"
            if not allowed:
                status, response = "REJECTED", f"Request rejected: {reason}"
            elif route == "unsupported":
                status, response = "UNSUPPORTED", "This question has no reviewed Retail operation."
            elif route == "clarification":
                status, response = "CLARIFICATION", "Ask about one metric or one topic at a time."
            else:
                try:
                    if route == "knowledge":
                        response = AGENTS[route].handle(query)
                        guide = reviewed_guide(query)
                        status = "SUCCESS" if guide and verified_guide_response(guide[0], response) else "UNSUPPORTED"
                    else:
                        status, response, evidence = AGENTS[route].handle(query)
                except Exception:
                    status, response = "ERROR", "Retail evidence could not be retrieved."
        return {
            "agent": AGENTS[route].name if route in AGENTS else route, "tool": route,
            "response": response, "status": status, "evidence": evidence,
            "injection_detected": route == "safety_filter",
            "latency_ms": round((time.perf_counter()-started)*1000,2),
            "timestamp": datetime.now(timezone.utc),
        }

def agent_safe(query, session_id="default"): return orchestrator.handle(query)
orchestrator = AgentOrchestrator()
print("AgentOrchestrator initialized with schema-aligned tools + safety filter.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5 — Evaluation and Interaction Logging
# MAGIC Checks the reviewed routes, statuses, exact rejection and clarification replies, grounded guides, and measured values for a fixed demo set. Persists the authored interactions, evaluation results, and the run receipt.
# MAGIC Anomaly and operations cases check the complete answer and ordered details against separate bounded reference queries.
# MAGIC Every case records the quality run and gate. A quality rerun invalidates earlier optional evidence even if scores have not changed.
# MAGIC Run one evaluation at a time. Reusing a failed run ID preserves its previous failure summary in pipeline_runs under a separate attempt ID.

# COMMAND ----------

# DBTITLE 1,Expanded Evaluation & Append Logging
def customer_reference_evidence():
    """Recompute both fixed customer questions from canonical scores and Silver orders."""
    segments = spark.sql("""SELECT segment_label, count(DISTINCT customer_id) AS n
        FROM pinned_churn_predictions GROUP BY segment_label LIMIT 4""").collect()
    # Independent fixed cutoff catches parsing and binding errors in the $1000 evaluation request.
    leaders = spark.sql(f"""SELECT customer_id, CAST(SUM(net_revenue) AS DECIMAL(22,2)) AS amount
        FROM {CAT}.retail_silver.fact_orders GROUP BY customer_id
        HAVING amount > 1000.00 ORDER BY amount DESC, customer_id LIMIT 10""").collect()
    return {"customer_segments": {r.segment_label: r.n for r in segments},
            "customers_above_revenue": [(r.customer_id, r.amount) for r in leaders]}


def collect_reference_evidence():
    """Read comparison values once from sources independent of the response formatter."""
    queries = {
        "total_revenue": f"SELECT ROUND(SUM(net_revenue),2) FROM {CAT}.retail_silver.fact_orders",
        "avg_order_value": f"""SELECT ROUND(try_divide(SUM(net_revenue), COUNT_IF(order_status <> 'Cancelled')),2)
            FROM {CAT}.retail_silver.fact_orders""",
        "total_orders": f"SELECT COUNT_IF(order_status <> 'Cancelled') FROM {CAT}.retail_silver.fact_orders",
        "cancelled_orders": f"SELECT COUNT_IF(order_status = 'Cancelled') FROM {CAT}.retail_silver.fact_orders",
        "active_customers": f"SELECT COUNT_IF(status='Active' AND is_current=true) FROM {CAT}.retail_silver.dim_customers",
        "high_churn_risk": "SELECT COUNT_IF(churn_probability >= .5) FROM pinned_churn_predictions",
        "predicted_churn_rate": """SELECT 100.0 * try_divide(COUNT_IF(churn_probability >= .5), COUNT(*))
            FROM pinned_churn_predictions""",
    }
    reference = {name: numeric_metric(name, spark.sql(statement).first()[0]) for name, statement in queries.items()}
    for metric, statement in grouped_sales_statements(
            f"{CAT}.retail_silver.fact_orders", "order_date", "net_revenue").items():
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows = spark.sql(statement).collect()
        reference[metric] = grouped_sales_evidence(rows, metric, now)
    totals = spark.sql(f"""SELECT COUNT_IF(status='PASS') AS passed, COUNT_IF(status='FAIL') AS failed,
        COUNT_IF(status='ERROR') AS errors, MIN(run_id) AS first_run, MAX(run_id) AS last_run,
        COUNT_IF(run_id IS NULL) AS missing_runs,
        ROUND(COUNT_IF(status='PASS') * 100.0 / NULLIF(COUNT(*), 0), 1) AS rate
        FROM {CAT}.retail_quality.quality_results""").first()
    gates = spark.sql(f"""SELECT evaluation_run_id, quality_gate_status
        FROM {CAT}.retail_gold.data_quality_kpi LIMIT 2""").collect()
    if (len(gates) == 1 and not totals["missing_runs"]
            and totals["first_run"] == totals["last_run"] == gates[0]["evaluation_run_id"]):
        reference.update(quality_score=numeric_metric("quality_score", totals["rate"]),
                         quality_gate=gates[0]["quality_gate_status"], quality_run_id=totals["first_run"])
    reference.update(customer_reference_evidence())
    reference.update(operational_reference_evidence(spark, CAT))
    reference["rule_counts"] = {"PASS": totals["passed"], "FAIL": totals["failed"], "ERROR": totals["errors"]}
    return reference


def verified_response(case, result, reference):
    category, _, expected_route, expected_status, subject = case
    if result["tool"] != expected_route or result["status"] != expected_status:
        return False
    if category == "knowledge":
        return verified_guide_response(subject, result["response"])
    evidence = result.get("evidence")
    if category in ("anomaly", "operations"):
        return verified_operational_response(category, result.get("response"), evidence, reference)
    if subject is None:
        return (evidence == {} and result.get("injection_detected") is (category == "safety")
                and result.get("response") in REVIEWED_NEGATIVE_REPLIES.get(category, ()))
    value = reference.get(subject)
    if value is None or evidence.get(subject) != value:
        return False
    response = result["response"]
    if category == "analytics":
        if subject == "customer_segments" and (not isinstance(value, dict) or not value):
            return False
        if subject == "customers_above_revenue" and not isinstance(value, list):
            return False
        expected = (grouped_sales_answer(subject, value) if subject in GROUPED_SALES
                    else metric_answer(subject, value, revenue_threshold(case[1])))
        return response == expected
    if category == "quality":
        counts = reference["rule_counts"]
        gate, run = reference.get("quality_gate"), reference.get("quality_run_id")
        return (gate in {"PASSED", "FAILED"} and isinstance(run, str) and bool(run.strip())
                and not (gate == "PASSED" and counts["ERROR"])
                and evidence.get("quality_gate") == gate and evidence.get("quality_run_id") == run
                and evidence.get("rule_counts") == counts
                and response == (f"Latest quality gate: {gate} | Pass rate: {value:.1f}% | "
                                 f"Passed: {counts['PASS']} | Failed: {counts['FAIL']} | Errors: {counts['ERROR']}"))
    return False


EVALUATION_SCHEMA = """evaluation_id string, question_type string, query string,
    expected_agent string, actual_agent string, tool_correct boolean, response_supported boolean,
    latency_ms double, evaluated_at timestamp, run_id string, source_revision string,
    contract_version int, expected_status string, actual_status string,
    curation_publication_id string, score_delta_version long, quality_run_id string, quality_gate string"""

INTERACTION_SCHEMA = """interaction_id string, session_id string, query string, agent_name string,
    tool_used string, route string, source_document_ids string, response_summary string, status string,
    latency_ms double, created_at timestamp"""

RUN_SCHEMA = """run_id string, notebook string, layer string, status string, rows_written long,
    start_time timestamp, end_time timestamp, duration_seconds double, project_version string,
    environment string, error_message string"""


def merge_evidence(table, stage, keys, *, update_if="TRUE"):
    spark.sql(f"""
        MERGE INTO {table} t USING {stage} s ON {keys}
        WHEN MATCHED AND {update_if} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def persist_terminal_run(status, reason, rows):
    finished = datetime.now(timezone.utc)
    duration = round((finished - _genai_start).total_seconds(), 2)
    spark.createDataFrame(
        [(RUN_ID, "05_genai_agent", "genai", status, rows, _genai_start, finished, duration,
          PROJECT_VERSION, "free-edition", reason)], RUN_SCHEMA
    ).createOrReplaceTempView("agent_terminal_run")
    table = f"{CAT}.retail_monitoring.pipeline_runs"
    keys = "t.run_id = s.run_id AND t.notebook = s.notebook"
    if status != "RUNNING":
        merge_evidence(table, "agent_terminal_run", keys)
        return

    # Capture the displaced failure in the same Delta commit as invalidation.
    # Only a canonical run ID can match the stage. Never copy diagnostic text.
    stage = f"""(
        SELECT * FROM agent_terminal_run
        UNION ALL
        SELECT concat(run_id, ':failed:', coalesce(CAST(unix_micros(start_time) AS STRING), 'unknown'),
                      ':', coalesce(CAST(unix_micros(end_time) AS STRING), 'unknown')) AS run_id,
               notebook, 'genai' AS layer, 'FAILED' AS status, rows_written,
               start_time, end_time, duration_seconds, CAST(NULL AS STRING) AS project_version,
               'free-edition' AS environment, CAST(NULL AS STRING) AS error_message
        FROM (
            SELECT p.run_id, p.notebook, p.status, p.rows_written, p.start_time, p.end_time,
                   p.duration_seconds, count(*) OVER () AS receipt_count
            FROM {table} p JOIN agent_terminal_run r
              ON p.run_id = r.run_id AND p.notebook = r.notebook
        ) prior
        WHERE CASE WHEN receipt_count > 1 THEN raise_error('Ambiguous evaluation receipts')
                   ELSE status = 'FAILED' END
    )"""
    merge_evidence(table, stage, keys, update_if="s.status = 'RUNNING'")


def execute_evaluation():
    # Invalidate same-ID terminal evidence before any changes. A failed repair cannot
    # reuse its earlier passing receipt. New runs use a different stable identity.
    persist_terminal_run("RUNNING", "", 0)
    written = 0
    try:
        chunk_count = index_documents()
        data_identity = evaluation_data_identity(spark, CAT)
        if pin_score_views(spark, CAT) != data_identity[1]:
            raise RuntimeError("Score generation changed while initializing agent evaluation.")
        reference = collect_reference_evidence()
        quality_identity = (reference.get("quality_run_id"), reference.get("quality_gate"))
        interaction_rows, evaluation_rows = [], []
        for i, case in enumerate(EVALUATION_CASES, 1):
            category, query, expected_route, expected_status, _ = case
            result = orchestrator.handle(query)
            supported = verified_response(case, result, reference)
            response, route, status = result["response"], result["tool"], result["status"]
            agent, elapsed, stamp = result["agent"], result["latency_ms"], result["timestamp"]
            # Keep failed case metadata, never persist unverified output or citations.
            if not supported:
                response = "Unverified response withheld."
            source_docs = ",".join(re.findall(r"\[(DEMO-[A-Z]+|[^\]]+_\d+)\]", response)) if route == "knowledge" else ""
            interaction_rows.append((f"{RUN_ID}-INT{i:03d}", RUN_ID, query, agent, route, route,
                                     source_docs, response[:1000], status, elapsed, stamp))
            evaluation_rows.append((evaluation_case_id(i), category, query, expected_route, route,
                                    route == expected_route, supported, elapsed, stamp, RUN_ID, SOURCE_REVISION,
                                    EVALUATION_CONTRACT_VERSION, expected_status, status, *data_identity,
                                    *quality_identity))

        if (evaluation_data_identity(spark, CAT) != data_identity
                or evaluation_quality_identity(spark, CAT) != quality_identity):
            raise RuntimeError("Retail data generation changed while evaluating agent responses.")

        interactions = f"{CAT}.retail_genai.agent_interactions"
        spark.sql(f"CREATE TABLE IF NOT EXISTS {interactions} ({INTERACTION_SCHEMA}) USING DELTA")
        spark.createDataFrame(interaction_rows, INTERACTION_SCHEMA).createOrReplaceTempView("agent_interaction_batch")
        merge_evidence(interactions, "agent_interaction_batch", "t.interaction_id = s.interaction_id")

        # One Delta commit replaces the latest complete evaluation and its schema.
        spark.createDataFrame(evaluation_rows, EVALUATION_SCHEMA).write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(f"{CAT}.retail_genai.evaluation_results")
        written = len(evaluation_rows)
        failed = sum(not row[6] for row in evaluation_rows)
        if failed:
            raise ValueError(f"{failed} evaluated answers did not match the reviewed contract.")
        if (evaluation_data_identity(spark, CAT) != data_identity
                or evaluation_quality_identity(spark, CAT) != quality_identity):
            raise RuntimeError("Retail data generation changed while publishing agent evidence.")
        persist_terminal_run("SUCCEEDED", "", written)
        print(f"Evaluation run {RUN_ID} | Knowledge chunks: {chunk_count} | Evaluated cases: {written} | All cases passed")
    except Exception:
        persist_terminal_run("FAILED", "Agent indexing, evaluation or evidence publication failed.", written)
        raise RuntimeError("Retail agent evaluation failed. Inspect the run receipt and evaluation rows.") from None


execute_evaluation()
