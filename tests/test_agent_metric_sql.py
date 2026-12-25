"""Execute the shipped agent metric SQL over generated local Spark inputs."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import ast
import math
import os
import time
from types import SimpleNamespace

import pytest
from pyspark.sql import Row, SparkSession

from test_retail_agent_evidence import CONTRACT, NOTEBOOKS, PUBLICATION, QUALITY, RUN, SCORE_VERSION, SOURCE, load, passing_rows


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]").appName("retail-agent-metric-sql")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("agent-metric-sql")))
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture
def knowledge_index(spark):
    """Run the real indexing and retrieval SQL against session-only views."""
    from pyspark.sql import functions as F

    replacements = {
        "demo.retail_bronze.knowledge_documents": "fixture_raw_documents",
        "demo.retail_genai.knowledge_documents": "fixture_indexed_documents",
        "demo.retail_genai.document_chunks": "fixture_chunks",
    }

    def execute(statement):
        statement = statement.strip()
        if statement.startswith("COMMENT ON TABLE"):
            return
        for canonical, fixture in replacements.items():
            statement = statement.replace(canonical, fixture)
        statement = statement.replace("CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW")
        assert statement.startswith(("WITH ", "CREATE OR REPLACE TEMP VIEW fixture_"))
        return spark.sql(statement)

    session = SimpleNamespace(sql=execute, table=lambda name: spark.table(replacements[name]))
    scope = load("05_genai_agent.py", {"index_documents", "RetrievalTool"}, CAT="demo", spark=session, F=F)

    def index(content):
        spark.createDataFrame([("doc", "Handbook", "Memo", "General", content, "2026-12-01", 1, "Active")],
                              "doc_id string, title string, doc_type string, topic string, content string, "
                              "effective_date string, version int, status string").createOrReplaceTempView("fixture_raw_documents")
        return scope["index_documents"]()

    yield index, scope["RetrievalTool"]()
    for fixture in reversed(list(replacements.values())):
        spark.catalog.dropTempView(fixture)


def test_index_unicode_whitespace_in_aggregate_and_projection(spark, knowledge_index):
    index, _ = knowledge_index
    # Unicode White_Space property, including NEL, NBSP and line separators.
    separators = ("\t\n\v\f\r \x85\xa0\u1680" + "".join(map(chr, range(0x2000, 0x200b)))
                  + "\u2028\u2029\u202f\u205f\u3000")
    with pytest.raises(ValueError, match="invalid identity or content"):
        index(separators)
    assert index("alpha" + separators + "beta\u200bgamma") == 1
    chunk = spark.table("fixture_chunks").first()
    assert (chunk.chunk_text, chunk.word_count) == ("alpha beta\u200bgamma", 2)


def test_index_preserves_search_terms_and_chunk_boundaries(spark, knowledge_index):
    index, retrieval = knowledge_index
    text = "Customer service policy."
    assert index("\t" + text + "\r\n" + "spaces\u00a0" * 497 + "Café\u2003rules! ") == 2
    rows = spark.table("fixture_chunks").orderBy("chunk_index").collect()
    assert [(r.chunk_id, r.word_count) for r in rows] == [("doc_001", 500), ("doc_002", 2)]
    assert rows[0].chunk_text == text + " spaces" * 497
    assert rows[1].chunk_text == "Café rules!"
    assert [r["chunk_id"] for r in retrieval.search("service policy")] == ["doc_001"]
    # A rerun must replace the index, even for words consisting entirely of
    # letters that the previous pattern misinterpreted as a character class.
    assert index("spaces") == 1
    assert spark.table("fixture_chunks").first().chunk_text == "spaces"


def test_index_rejects_all_whitespace_before_replacement(spark, knowledge_index):
    index, _ = knowledge_index
    with pytest.raises(ValueError, match="invalid identity or content"):
        index("\t \r\n\u00a0\u2003")
    assert not spark.catalog.tableExists("fixture_indexed_documents")
    assert not spark.catalog.tableExists("fixture_chunks")


def metric_tool(spark, at=None):
    def execute(statement):
        # Substitute only the fixture relation; all projection, grouping,
        # interval and evidence validation comes from the real notebook class.
        statement = statement.replace("workspace.retail_gold.daily_sales_summary", "agent_sales_fixture")
        statement = statement.replace("workspace.retail_gold.data_quality_kpi", "agent_quality_fixture")
        if at is not None:
            # Freeze only Spark's query clock to make inclusive freshness
            # boundaries deterministic while executing its real predicates.
            stamp = at.astimezone(timezone.utc).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
            statement = statement.replace("current_timestamp()", f"TIMESTAMP '{stamp}'")
        return spark.sql(statement)
    scope = load("05_genai_agent.py", {"MetricTool", "grouped_sales_statements"},
                 CAT="workspace", spark=SimpleNamespace(sql=execute))
    return scope["MetricTool"]()


@pytest.mark.parametrize("passed, expected", [(1, 6.3), (13, 81.3)])
def test_quality_agent_reconciles_spark_rounding_and_rejects_mismatched_kpi(spark, passed, expected):
    # Both rates end exactly halfway between tenths. Use the producer's Spark expression.
    spark.sql(f"""SELECT 'orders' dataset, IF(id < {passed}, 'PASS', 'FAIL') status, 'run-A' run_id,
                  CAST(id AS STRING) rule_id, 'critical' severity, 10 total_records FROM range(16)""").createTempView("agent_quality_rules")
    try:
        def execute(statement):
            return spark.sql(statement.replace("workspace.retail_quality.quality_results", "agent_quality_rules")
                             .replace("workspace.retail_gold.data_quality_kpi", "agent_quality_fixture"))
        scope = load("05_genai_agent.py", {"MetricTool", "SQLTool", "QualityAgent", "QUALITY_SUMMARY_QUERY"},
                     CAT="workspace", spark=SimpleNamespace(sql=execute))
        scope["TOOLS"] = {"metric": scope["MetricTool"](), "sql": scope["SQLTool"]()}
        for adjustment in ("0.0", "-0.1"):
            spark.sql(f"""SELECT COUNT(*) AS total_rules, CURRENT_TIMESTAMP() AS evaluated_at,
                          COUNT_IF(status='PASS') total_passed, COUNT_IF(status='FAIL') total_failed,
                          COUNT_IF(status='ERROR') total_errors,
                          ROUND(COUNT_IF(status='PASS')*100.0/NULLIF(COUNT(*),0),1) + {adjustment} AS overall_pass_rate_pct,
                          MAX(run_id) AS evaluation_run_id, 'FAILED' AS quality_gate_status
                          FROM agent_quality_rules""").createOrReplaceTempView("agent_quality_fixture")
            status, answer, evidence = scope["QualityAgent"]().handle("How is data quality?")
            if adjustment == "0.0":
                assert status == "SUCCESS" and f"Pass rate: {expected:.1f}%" in answer
                assert evidence == {"quality_score": expected, "quality_gate": "FAILED", "quality_run_id": "run-A",
                                    "rule_counts": {"PASS": passed, "FAIL": 16 - passed, "ERROR": 0}}
            else:
                assert status == "UNAVAILABLE" and not evidence
    finally:
        spark.catalog.dropTempView("agent_quality_fixture")
        spark.catalog.dropTempView("agent_quality_rules")


@pytest.mark.parametrize("metric", ["revenue_by_channel", "daily_sales_trend"])
def test_actual_grouped_sales_sql_matches_closed_calendar_fixture(spark, metric):
    today = spark.sql("SELECT current_date() AS today").first().today
    oldest = today - timedelta(days=29)
    data = [(today, "web", Decimal("3.30")), (today, "store", Decimal("4.44")), (oldest, "web", Decimal("-1.00")),
            (today - timedelta(days=30), "web", Decimal("999.00")),
            (today + timedelta(days=1), "web", Decimal("999.00"))]
    spark.createDataFrame(data, "order_date date, channel string, total_revenue decimal(22,2)").createTempView("agent_sales_fixture")
    try:
        result = metric_tool(spark).get(metric)
        expected = ({"store": Decimal("4.44"), "web": Decimal("2.30")} if metric == "revenue_by_channel"
                    else {oldest.isoformat(): Decimal("-1.00"), today.isoformat(): Decimal("7.74")})
        assert result == {"status": "OK", "value": expected}
    finally:
        spark.catalog.dropTempView("agent_sales_fixture")


def test_grouped_sales_reference_preserves_multiple_orders_per_date_and_channel(spark):
    today = spark.sql("SELECT current_date() AS today").first().today
    rows = [(today, "web", Decimal("1.10")), (today, "web", Decimal("2.20"))]
    spark.createDataFrame(rows, "order_date date, channel string, net_revenue decimal(22,2)").createTempView("agent_order_fixture")
    try:
        scope = load("05_genai_agent.py", {"grouped_sales_statements"})
        statements = scope["grouped_sales_statements"]("agent_order_fixture", "order_date", "net_revenue")
        observations = spark.sql(statements["revenue_by_channel"]).collect()
        assert [(row.dimension, row.val) for row in observations] == [("web", Decimal("3.30"))]
    finally:
        spark.catalog.dropTempView("agent_order_fixture")


@pytest.mark.parametrize("metric", ["revenue_by_channel", "daily_sales_trend"])
@pytest.mark.parametrize("bad_row", ["duplicate", "null_amount", "null_channel"])
def test_grouped_sales_refuses_corrupt_gold_grain_instead_of_partial_amount(spark, metric, bad_row):
    today = spark.sql("SELECT current_date() AS today").first().today
    rows = [(today, "web", Decimal("1.10")), (today, "store", Decimal("4.44"))]
    rows.append({
        "duplicate": (today, "web", Decimal("2.20")),
        "null_amount": (today, "mobile", None),
        "null_channel": (today, None, Decimal("3.30")),
    }[bad_row])
    spark.createDataFrame(rows, "order_date date, channel string, total_revenue decimal(22,2)").createTempView("agent_sales_fixture")
    try:
        assert metric_tool(spark).get(metric)["status"] == "UNAVAILABLE"
    finally:
        spark.catalog.dropTempView("agent_sales_fixture")


@pytest.mark.parametrize("change", [None, "empty", "duplicate", "mixed_generation", "invalid_flag", "stale", "future"])
def test_actual_predicted_rate_sql_requires_one_fresh_complete_cohort(spark, change):
    now = datetime.now(timezone.utc)
    rows = [("c1", 1, "run", now), ("c2", 0, "run", now), ("c3", 0, "run", now)]
    if change == "empty":
        rows = []
    elif change == "duplicate":
        rows.append(rows[0])
    elif change == "mixed_generation":
        rows[0] = ("c1", 1, "other", now)
    elif change == "invalid_flag":
        rows[0] = ("c1", None, "run", now)
    elif change in {"stale", "future"}:
        offset = timedelta(hours=-49 if change == "stale" else 1)
        rows[0] = ("c1", 1, "run", now + offset)
    spark.createDataFrame(rows, "customer_id string, churn_predicted int, scoring_run_id string, scored_at timestamp").createTempView("pinned_churn_predictions")
    try:
        result = metric_tool(spark).get("predicted_churn_rate")
        if change is None:
            assert result == {"status": "OK", "metric": "predicted_churn_rate", "value": 33.33}
        else:
            assert result["status"] == "UNAVAILABLE"
            assert "value" not in result
    finally:
        spark.catalog.dropTempView("pinned_churn_predictions")


@pytest.mark.parametrize("driver_timezone", ["UTC", "America/Chicago"])
def test_actual_metric_freshness_boundaries_are_driver_timezone_independent(spark, driver_timezone):
    previous_timezone = os.environ.get("TZ")
    os.environ["TZ"] = driver_timezone
    time.tzset()
    at = datetime.now(timezone.utc)
    timestamps = [(at - timedelta(hours=1), True), (at - timedelta(hours=48), True),
                  (at - timedelta(hours=48, microseconds=1), False),
                  (at, True), (at + timedelta(microseconds=1), False)]
    tool = metric_tool(spark, at)
    try:
        for stamp, expected_fresh in timestamps:
            scores = spark.createDataFrame([("c", 1, 1, "run", stamp)],
                "customer_id string, churn_predicted int, is_anomaly int, scoring_run_id string, scored_at timestamp")
            scores.createOrReplaceTempView("pinned_churn_predictions")
            scores.createOrReplaceTempView("pinned_anomaly_scores")
            spark.createDataFrame([(95.0, 40, 38, 2, 0, stamp, "quality-run", "PASSED")],
                "overall_pass_rate_pct double, total_rules long, total_passed long, total_failed long, "
                "total_errors long, evaluated_at timestamp, "
                "evaluation_run_id string, quality_gate_status string").createOrReplaceTempView("agent_quality_fixture")
            for metric in ("high_churn_risk", "predicted_churn_rate", "anomaly_count", "quality_score"):
                result = tool.get(metric)
                assert result["status"] == ("OK" if expected_fresh else "UNAVAILABLE"), (
                    driver_timezone, metric, stamp, result)
    finally:
        for name in ("pinned_churn_predictions", "pinned_anomaly_scores", "agent_quality_fixture"):
            spark.catalog.dropTempView(name)
        if previous_timezone is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_timezone
        time.tzset()


@pytest.mark.parametrize("driver_timezone", ["UTC", "America/Chicago"])
@pytest.mark.parametrize("method", ["get_alerts", "get_pipeline_status"])
def test_actual_alert_freshness_boundaries_are_driver_timezone_independent(spark, driver_timezone, method):
    previous_timezone = os.environ.get("TZ")
    os.environ["TZ"] = driver_timezone
    time.tzset()
    at = datetime.now(timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return at if tz is not None else at.replace(tzinfo=None)

    def execute(statement):
        stamp = at.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
        return spark.sql(statement.replace("workspace.retail_monitoring.pipeline_runs", "agent_runs_fixture")
                         .replace("current_timestamp()", f"TIMESTAMP '{stamp}'"))
    scope = load("05_genai_agent.py", {"AlertTool"}, CAT="workspace", math=math,
                 datetime=Clock, spark=SimpleNamespace(sql=execute))
    tool = scope["AlertTool"]()
    timestamps = [(at - timedelta(hours=1), True), (at - timedelta(hours=48), True),
                  (at - timedelta(hours=48, microseconds=1), False),
                  (at, True), (at + timedelta(hours=1), False), (None, False)]
    try:
        for stamp, expected_fresh in timestamps:
            spark.createDataFrame([("customer", 0.8, "high", stamp)],
                "entity_id string, anomaly_score double, severity string, detected_at timestamp"
            ).createOrReplaceTempView("pinned_anomaly_events")
            spark.createDataFrame([("run", "04_ml_training", "gold", "SUCCEEDED", stamp)],
                "run_id string, notebook string, layer string, status string, end_time timestamp"
            ).createOrReplaceTempView("agent_runs_fixture")
            if expected_fresh:
                assert len(getattr(tool, method)()) == 1, (driver_timezone, method, stamp)
            else:
                with pytest.raises(RuntimeError, match="evidence"):
                    getattr(tool, method)()
    finally:
        for name in ("pinned_anomaly_events", "agent_runs_fixture"):
            spark.catalog.dropTempView(name)
        if previous_timezone is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_timezone
        time.tzset()


@pytest.mark.parametrize("driver_timezone", ["UTC", "America/Chicago"])
def test_actual_optional_evaluation_collectors_preserve_utc_instants(spark, driver_timezone):
    previous_timezone = os.environ.get("TZ")
    os.environ["TZ"] = driver_timezone
    time.tzset()
    at = datetime.now(timezone.utc)
    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text())
    optional = next(node for node in tree.body if isinstance(node, ast.If)
                    and isinstance(node.test, ast.Name) and node.test.id == "validate_optional")
    code = compile(ast.Module(body=[optional], type_ignores=[]), "optional-evaluation", "exec")
    widgets = SimpleNamespace(text=lambda *args: None,
        get=lambda name: {"deployed_source_revision": SOURCE, "evaluation_run_id": RUN}[name])
    timestamps = [(at - timedelta(hours=1), True), (at - timedelta(hours=48), True),
                  (at - timedelta(hours=48, microseconds=1), False),
                  (at, True), (at + timedelta(hours=1), False), (None, False)]
    # Isolate age from chronology. The original age boundaries remain inclusive.
    earliest = at - timedelta(hours=48)
    mid = at - timedelta(hours=1)
    # (receipt start, one case time, receipt end, foreign row, expected result)
    cases = [(earliest, stamp, at, False, valid) for stamp, valid in timestamps]
    cases += [(earliest, earliest, stamp, False, valid) for stamp, valid in timestamps]
    cases += [
        (mid, mid, mid, False, True),
        (mid, mid - timedelta(microseconds=1), at, False, False),
        (earliest, mid + timedelta(microseconds=1), mid, False, False),
        (at, mid, earliest, False, False),
        (None, mid, at, False, False),
        (mid, mid, at, True, False),
    ]
    try:
        schema = spark.createDataFrame([{**row, "evaluated_at": at} for row in passing_rows()]).schema
        for started, evaluated, finished, foreign, valid in cases:
            # One mismatched case is enough to invalidate a same-ID repair.
            rows = [{**row, "evaluated_at": finished} for row in passing_rows()]
            rows[0]["evaluated_at"] = evaluated
            # evaluation_results is replaced per invocation, never an append-only history.
            extra = [dict(rows[0], run_id="c" * 32)] if foreign else []
            evaluations = spark.createDataFrame(rows + extra, schema)
            spark.createDataFrame([(RUN, "05_genai_agent", "SUCCEEDED", len(rows), started, finished)],
                "run_id string, notebook string, status string, rows_written long, "
                "start_time timestamp, end_time timestamp"
            ).createOrReplaceTempView("agent_runs_fixture")
            observed = []
            fixture = SimpleNamespace(table=lambda _: evaluations,
                sql=lambda query: spark.sql(query.replace(
                    "workspace.retail_monitoring.pipeline_runs", "agent_runs_fixture")))
            scope = {**CONTRACT, "spark": fixture, "dbutils": SimpleNamespace(widgets=widgets),
                     "CAT": "workspace", "validate_optional": True, "datetime": datetime,
                     "timezone": timezone, "timedelta": timedelta,
                     "NOW": at.replace(tzinfo=None), "add": lambda *args: observed.append(args),
                     "evaluation_data_identity": lambda *args: (PUBLICATION, SCORE_VERSION),
                     "evaluation_quality_identity": lambda *args: QUALITY}
            exec(code, scope)
            assert observed[0][2] == ("PASS" if valid else "FAIL"), (
                driver_timezone, started, evaluated, finished, foreign, observed)
    finally:
        spark.catalog.dropTempView("agent_runs_fixture")
        if previous_timezone is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_timezone
        time.tzset()


@pytest.mark.parametrize("driver_timezone", ["UTC", "America/Chicago"])
def test_actual_agent_and_validation_writers_preserve_utc_instants(spark, driver_timezone):
    previous_timezone = os.environ.get("TZ")
    os.environ["TZ"] = driver_timezone
    time.tzset()
    at = datetime(2026, 12, 14, 12, 34, 56, 123456, tzinfo=timezone.utc)
    expected_micros = ((at - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1))
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return at if tz is not None else at.replace(tzinfo=None)
    try:
        scope = load("05_genai_agent.py", {"AgentOrchestrator", "persist_terminal_run", "RUN_SCHEMA", "_genai_start"},
                     CAT="workspace", datetime=Clock, AGENTS={}, spark=spark, RUN_ID=RUN,
                     PROJECT_VERSION="fixture", merge_evidence=lambda *args: None)
        result = scope["AgentOrchestrator"]().handle("")
        observed = spark.createDataFrame([(result["timestamp"],)], "stamp timestamp").selectExpr(
            "unix_micros(stamp) AS stamp").first().stamp
        assert observed == expected_micros, (driver_timezone, "interaction/evaluation timestamp", observed)
        scope["persist_terminal_run"]("SUCCEEDED", "", 1)
        terminal = spark.table("agent_terminal_run").selectExpr(
            "unix_micros(start_time) AS start", "unix_micros(end_time) AS end").first()
        assert terminal.start == terminal.end == expected_micros

        validation = load("07_runtime_validation.py", {"NOW_UTC", "NOW", "checks", "add"},
                          datetime=Clock, Row=Row, RUN_ID=RUN)
        validation["add"]("fixture", "genai", "PASS", 1, 1)
        observed = spark.createDataFrame(validation["checks"]).selectExpr(
            "unix_micros(evaluated_at) AS stamp").first().stamp
        assert observed == expected_micros, (driver_timezone, "validation timestamp", observed)
        terminal_scope = load("07_runtime_validation.py", {
            "validation_status", "validation_finished", "_val_duration", "run_df"},
            datetime=Clock, spark=spark, counts={}, checks=validation["checks"], RUN_ID=RUN,
            NOW=validation["NOW"], NOW_UTC=validation.get("NOW_UTC"), PROJECT_VERSION="fixture")
        terminal = terminal_scope["run_df"].selectExpr(
            "unix_micros(start_time) AS start", "unix_micros(end_time) AS end").first()
        assert terminal.start == terminal.end == expected_micros
    finally:
        spark.catalog.dropTempView("agent_terminal_run")
        if previous_timezone is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_timezone
        time.tzset()


def test_segment_distribution_and_strict_revenue_cutoff_reconcile_independent_inputs(spark):
    now = datetime.now(timezone.utc)
    scores = [("C0000001", "Low frequency", "run", now),
              ("C0000002", "Low frequency", "run", now),
              ("C0000003", "High frequency", "run", now)]
    score_schema = "customer_id string, segment_label string, scoring_run_id string, scored_at timestamp"
    def publish(rows):
        spark.createDataFrame(rows, score_schema).createOrReplaceTempView("pinned_customer_segments")
    publish(scores)
    spark.createDataFrame(scores, score_schema).createOrReplaceTempView("pinned_churn_predictions")
    spend = [(f"C{i:07d}", Decimal("1000.00") if i == 1 else Decimal("1000.01")) for i in range(1, 14)]
    spark.createDataFrame(spend, "customer_id string, total_revenue decimal(22,2)").createOrReplaceTempView("kpis")
    orders = [(k, v - Decimal("500")) for k, v in spend] + [(k, Decimal("500")) for k, _ in spend]
    spark.createDataFrame(orders, "customer_id string, net_revenue decimal(22,2)").createOrReplaceTempView("orders")
    spark.sql("SELECT current_date() report_date, 13 total_customers").createOrReplaceTempView("executive")
    def execute(statement, args=None):
        return spark.sql(statement.replace("workspace.retail_gold.customer_kpis", "kpis")
                         .replace("workspace.retail_silver.fact_orders", "orders")
                         .replace("workspace.retail_gold.executive_kpi", "executive"), args=args)
    scope = load("05_genai_agent.py", {"MetricTool", "customer_reference_evidence"},
                 CAT="workspace", spark=SimpleNamespace(sql=execute))
    tool = scope["MetricTool"]()
    expected = {"customer_segments": {"High frequency": 1, "Low frequency": 2},
                "customers_above_revenue": [(f"C{i:07d}", Decimal("1000.01")) for i in range(2, 12)]}
    assert scope["customer_reference_evidence"]() == expected
    assert tool.get("customer_segments")["value"] == expected["customer_segments"]
    assert tool.get("customers_above_revenue", Decimal("1000"))["value"] == expected["customers_above_revenue"]
    assert tool.get("customers_above_revenue", Decimal("1000.01"))["value"] == []
    for rows in ([], scores + [scores[0]], [scores[0], (*scores[1][:2], "other", now)],
                 [(*scores[0][:3], now - timedelta(days=3))], [(scores[0][0], None, "run", now)]):
        publish(rows)
        assert tool.get("customer_segments")["status"] == "UNAVAILABLE"
    spark.createDataFrame([("Unreviewed identifier", spend[0][1])] + spend[1:],
                          "customer_id string, total_revenue decimal(22,2)").createOrReplaceTempView("kpis")
    assert tool.get("customers_above_revenue", Decimal("1000"))["status"] == "UNAVAILABLE"
    spark.createDataFrame(spend, "customer_id string, total_revenue decimal(22,2)").createOrReplaceTempView("kpis")
    spark.sql("SELECT current_date() report_date, 14 total_customers").createOrReplaceTempView("executive")
    assert tool.get("customers_above_revenue", Decimal("1000"))["status"] == "UNAVAILABLE"
    for name in ("pinned_customer_segments", "pinned_churn_predictions", "kpis", "orders", "executive"):
        spark.catalog.dropTempView(name)


def test_actual_dashboard_bands_separate_model_flag_from_display_and_unknown(spark):
    source = ast.parse((NOTEBOOKS / "RESULTS_DASHBOARD.py").read_text(encoding="utf-8"))
    statement, = [node.value for node in ast.walk(source) if isinstance(node, ast.Constant)
                  and isinstance(node.value, str) and "as risk_band" in node.value]
    probabilities = [None, float("nan"), float("inf"), -0.1, 1.1, 0.39, 0.4, 0.5, 0.6, 0.7, 1.0]
    spark.createDataFrame([(p,) for p in probabilities], "churn_probability double").createOrReplaceTempView(
        "pinned_churn_predictions")
    actual = {r.risk_band: (r.customer_count, r.avg_churn_pct) for r in spark.sql(statement).collect()}
    assert actual == {"Unknown": (5, None), "Low (<40%)": (1, 39.0),
                      "Medium (40% to <70%)": (3, 50.0), "High (>=70%)": (2, 85.0)}
    spark.catalog.dropTempView("pinned_churn_predictions")


@pytest.mark.parametrize("fault", [None, "mixed", "duplicate", "bad_flag", "stale", "future",
                                    "invalid_anomaly_flag", "nonfinite_anomaly", "other_publication",
                                    "duplicate_publication", "pending_publication", "mixed_stamp",
                                    "mixed_model", "mixed_cutoff", "future_cutoff"])
def test_app_score_surfaces_require_one_valid_scored_population(spark, monkeypatch, fault):
    from test_app_rendering import load_retail_app

    app = load_retail_app(monkeypatch)
    now = datetime.now(timezone.utc)
    data = [("A", "run", now, "Low frequency", 0, 0.05, 0, -0.2),
            ("B", "run", now, "Low frequency", 0, 0.45, 0, -0.4),
            ("C", "run", now, "High frequency", 1, 0.75, 1, 0.3)]
    if fault == "mixed":
        data[0] = ("A", "other", *data[0][2:])
    elif fault == "duplicate":
        data.append(data[0])
    elif fault == "bad_flag":
        data[0] = (*data[0][:4], 1, *data[0][5:])
    elif fault == "stale":
        data[0] = (*data[0][:2], now - timedelta(hours=49), *data[0][3:])
    elif fault == "future":
        data[0] = (*data[0][:2], now + timedelta(hours=1), *data[0][3:])
    elif fault == "invalid_anomaly_flag":
        data[0] = (*data[0][:6], 1, data[0][7])
    elif fault == "nonfinite_anomaly":
        data[0] = (*data[0][:7], float("inf"))
    date = now.date()
    data = [(*row, "publication", "training", date) for row in data]
    if fault == "other_publication":
        data[0] = (*data[0][:8], "older", "training", date)
    elif fault == "mixed_stamp":
        data[0] = (*data[0][:2], now - timedelta(minutes=1), *data[0][3:])
    elif fault == "mixed_model":
        data[0] = (*data[0][:9], "other-training", date)
    elif fault == "mixed_cutoff":
        data[0] = (*data[0][:10], date - timedelta(days=1))
    elif fault == "future_cutoff":
        data = [(*row[:10], date + timedelta(days=1)) for row in data]
    receipts = [("retail_silver_gold", "publication", "PUBLISHED", "v1", "v1", now)]
    if fault == "duplicate_publication":
        receipts.append(("retail_silver_gold", "other", "VERIFYING", "v1", "v2", now))
    elif fault == "pending_publication":
        receipts = [("retail_silver_gold", "publication", "VERIFYING", "v1", "v2", now)]
    spark.createDataFrame(receipts, "dataset_group string, publication_id string, status string, "
                          "published_version string, candidate_version string, published_at timestamp"
                          ).createTempView("app_score_publication")
    spark.createDataFrame(data, "customer_id string, scoring_run_id string, scored_at timestamp, "
                          "segment_label string, churn_predicted int, churn_probability double, "
                          "is_anomaly int, anomaly_score_raw double, scoring_publication_id string, "
                          "model_run_id string, feature_cutoff date").createTempView("app_scores")
    try:
        def query(statement, source="app_scores"):
            return spark.sql(statement.replace(f"{app.CATALOG}.retail_ml.churn_predictions", source)
                             .replace(f"{app.CATALOG}.retail_monitoring.curation_publication",
                                      "app_score_publication")).collect()

        dashboard = query(app.METRIC_QUERIES["scores"])
        anomaly = query(app.QUERIES["anomaly"])
        churn = query(app.QUERIES["churn"])
        segments = query(app.QUERIES["segment"])
        if fault:
            assert dashboard == anomaly == churn == segments == []
        else:
            assert {row.predicted_churn_rate_pct for row in churn} == {33.33}
            assert {row.churn_predicted: row["count"] for row in churn} == {0: 2, 1: 1}
            assert {row.segment_label: row["count"] for row in segments} == {"Low frequency": 2, "High frequency": 1}
            assert [(row.total_anomalies, row.avg_score) for row in anomaly] == [(1, 0.3)]
            total, = [row for row in dashboard if row.is_total == 1]
            assert (total.customers, total.anomaly_count, total.churn_count) == (3, 1, 1)
            spark.createDataFrame([(*row[:6], 0, -0.5, *row[8:]) for row in data],
                                  spark.table("app_scores").schema).createTempView("clean_scores")
            try:
                zero, = query(app.QUERIES["anomaly"], "clean_scores")
                assert (zero.total_anomalies, zero.avg_score) == (0, None)
            finally:
                spark.catalog.dropTempView("clean_scores")
    finally:
        spark.catalog.dropTempView("app_scores")
        spark.catalog.dropTempView("app_score_publication")


def test_app_quality_rejects_ambiguous_stale_and_inconsistent_receipts(spark, monkeypatch):
    from test_app_rendering import load_retail_app
    app = load_retail_app(monkeypatch)
    statement = app.METRIC_QUERIES["quality"]
    assert statement == app.QUERIES["pass_rate"]
    source = f"{app.CATALOG}.retail_gold.data_quality_kpi"
    cutoff = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
    query = statement.replace(source, "quality_receipts").replace(
        "current_timestamp()", "TIMESTAMP '2026-12-19 12:00:00'")
    good = (cutoff.date(), cutoff, "run-a", "PASSED", 16, 13, 3, 0, 81.3)
    schema = ("report_date date, evaluated_at timestamp, evaluation_run_id string, quality_gate_status string, "
              "total_rules long, total_passed long, total_failed long, total_errors long, overall_pass_rate_pct double")

    def observed(*receipts):
        spark.createDataFrame(list(receipts), schema).createOrReplaceTempView("quality_receipts")
        return spark.sql(query).collect()

    try:
        assert observed(good)[0].overall_pass_rate_pct == 81.3
        assert not observed(good, good)
        assert not observed(good, (*good[:2], "run-b", *good[3:]))
        for index, value in [(1, cutoff + timedelta(microseconds=1)), (1, cutoff - timedelta(hours=49)),
                             (2, " "), (2, "\t\n"), (3, "PENDING"), (4, 0), (5, None), (6, 2), (7, -1), (8, 81.2)]:
            assert not observed((*good[:index], value, *good[index+1:])), (index, value)
        assert not observed((good[0], cutoff, "run", "PASSED", 1, 0, 0, 1, 0.0))
        assert observed((good[0], cutoff - timedelta(hours=48), "run", "FAILED", 1, 0, 0, 1, 0.0))[0].total_passed == 0
    finally:
        spark.catalog.dropTempView("quality_receipts")


def test_agent_repair_stages_only_the_prior_failed_attempt(spark):
    """Run the actual start MERGE source against generated Spark receipts."""
    staged = []

    def execute(statement):
        # Local Spark has no Delta MERGE. Evaluate its entire USING relation.
        source = statement.split(" USING ", 1)[1].rsplit(" s ON ", 1)[0]
        staged.append(spark.sql("SELECT * FROM " + source.replace(
            "workspace.retail_monitoring.pipeline_runs", "agent_previous_runs")).collect())

    at = datetime(2026, 12, 14, 12, tzinfo=timezone.utc)
    scope = load("05_genai_agent.py", {"persist_terminal_run", "RUN_SCHEMA", "merge_evidence"},
                 CAT="workspace", RUN_ID=RUN, PROJECT_VERSION="fixture", _genai_start=at,
                 spark=SimpleNamespace(createDataFrame=spark.createDataFrame, sql=execute))

    def start(previous):
        spark.createDataFrame(previous, scope["RUN_SCHEMA"]).createOrReplaceTempView("agent_previous_runs")
        scope["persist_terminal_run"]("RUNNING", "", 0)
        return staged.pop()

    def prior(run=RUN, notebook="05_genai_agent", status="FAILED", stamp=at):
        return (run, notebook, "genai", status, 7, stamp, stamp + timedelta(seconds=6), 6.0,
                "private version", "private environment", "private diagnostic")

    unrelated = [prior(run="c" * 32), prior(notebook="other_notebook")]
    try:
        for previous in ([], unrelated, [prior(status="RUNNING")], [prior(status="SUCCEEDED")]):
            rows = start(previous)
            assert [(r.run_id, r.status) for r in rows] == [(RUN, "RUNNING")]
        rows = start(unrelated + [prior()])
        assert len(rows) == 2
        current, = [r for r in rows if r.run_id == RUN]
        assert current.status == "RUNNING" and current.rows_written == 0
        failed, = [r for r in rows if r.status == "FAILED"]
        assert failed.run_id.startswith(RUN + ":failed:") and failed.notebook == "05_genai_agent"
        assert failed.rows_written == 7 and failed.duration_seconds == 6.0
        assert "private" not in str(failed)
        replay, = [r for r in start([prior()]) if r.status == "FAILED"]
        assert replay == failed
        next_failure, = [r for r in start([prior(stamp=at + timedelta(microseconds=1)), failed])
                         if r.status == "FAILED"]
        assert next_failure.run_id != failed.run_id
        assert len(start([current, failed])) == 1
        with pytest.raises(Exception, match="Ambiguous evaluation receipts"):
            start([prior(), prior(status="SUCCEEDED")])
    finally:
        spark.catalog.dropTempView("agent_previous_runs")
        spark.catalog.dropTempView("agent_terminal_run")


def test_quality_agent_checks_gate_counts_and_unique_rule_ids(spark):
    calls = []

    def execute(statement):
        calls.append(statement)
        return spark.sql(statement.replace("workspace.retail_quality.quality_results", "agent_quality_rules")
                         .replace("workspace.retail_gold.data_quality_kpi", "agent_quality_fixture"))

    scope = load("05_genai_agent.py", {"MetricTool", "SQLTool", "QualityAgent", "QUALITY_SUMMARY_QUERY"},
                 CAT="workspace", spark=SimpleNamespace(sql=execute))
    scope["TOOLS"] = {"metric": scope["MetricTool"](), "sql": scope["SQLTool"]()}

    def check(expected, status="ERROR", severity="warning", gate="PASSED", errors=None, total=10, rule="QR002"):
        errors = int(status == "ERROR") if errors is None else errors
        passed = 1 + int(status == "PASS")
        spark.createDataFrame([("orders", "run-A", "QR001", "PASS", "critical", 10),
                               ("customers", "run-A", rule, status, severity, total)],
                              "dataset string, run_id string, rule_id string, status string, "
                              "severity string, total_records long").createOrReplaceTempView("agent_quality_rules")
        spark.sql(f"""SELECT 2 AS total_rules, CURRENT_TIMESTAMP() AS evaluated_at,
            {50 * passed}.0 AS overall_pass_rate_pct, 'run-A' AS evaluation_run_id, '{gate}' AS quality_gate_status,
            {passed} AS total_passed, {2 - passed - errors} AS total_failed, {errors} AS total_errors"""
        ).createOrReplaceTempView("agent_quality_fixture")
        calls.clear()
        observed, answer, evidence = scope["QualityAgent"]().handle("Data quality status")
        assert observed == expected, (status, severity, gate, rule, answer)
        assert len(calls) == 2 and calls[-1] == scope["QUALITY_SUMMARY_QUERY"]
        if expected == "SUCCESS":
            assert f"Latest quality gate: {gate}" in answer and evidence["quality_gate"] == gate
        else:
            assert not evidence

    try:
        check("UNAVAILABLE")  # PASSED contradicts an execution error, even a warning.
        check("UNAVAILABLE", gate="FAILED", errors=0)  # Same pass rate, moved ERROR to FAIL.
        check("UNAVAILABLE", status="FAIL", severity="critical")
        check("UNAVAILABLE", status="FAIL", severity="error")
        check("UNAVAILABLE", status="FAIL", total=0)
        for invalid in ("QR001", None, "", "\t"):
            check("UNAVAILABLE", status="FAIL", rule=invalid)
        check("SUCCESS", gate="FAILED")
        check("SUCCESS", status="PASS", gate="FAILED")  # Publication itself may fail.
        check("SUCCESS", status="FAIL", severity="warning")
        check("SUCCESS", status="FAIL", severity="informational")
    finally:
        spark.catalog.dropTempView("agent_quality_fixture")
        spark.catalog.dropTempView("agent_quality_rules")


def test_quality_reference_uses_singleton_gate_for_exact_rule_run(spark):
    statements = []

    def execute(statement):
        if "retail_quality.quality_results" in statement:
            relation = "(SELECT 'run-A' run_id, 'PASS' status FROM range(3))"
            source = "workspace.retail_quality.quality_results"
        elif "retail_gold.data_quality_kpi" in statement:
            relation = "reference_gate"
            source = "workspace.retail_gold.data_quality_kpi"
        else:
            return SimpleNamespace(first=lambda: (1,))  # Unrelated agent metrics.
        statements.append(statement)
        return spark.sql(statement.replace(source, relation))

    scope = load("05_genai_agent.py", {"collect_reference_evidence"},
                 CAT="workspace", spark=SimpleNamespace(sql=execute),
                 grouped_sales_statements=lambda *_: {}, customer_reference_evidence=lambda: {},
                 operational_reference_evidence=lambda *_: {})
    gate = ("run-A", "FAILED")
    try:
        for receipts in ([gate], [], [gate, gate], [("run-B", "FAILED")]):
            spark.createDataFrame(receipts, "evaluation_run_id string, quality_gate_status string"
                                  ).createOrReplaceTempView("reference_gate")
            statements.clear()
            reference = scope["collect_reference_evidence"]()
            assert len(statements) == 2
            assert reference["rule_counts"] == {"PASS": 3, "FAIL": 0, "ERROR": 0}
            if receipts == [gate]:
                assert reference["quality_gate"] == "FAILED" and reference["quality_run_id"] == "run-A"
                assert reference["quality_score"] == 100.0
            else:
                assert "quality_score" not in reference
    finally:
        spark.catalog.dropTempView("reference_gate")


def test_optional_quality_identity_reconciles_current_rules_and_kpi(spark):
    identify = CONTRACT["evaluation_quality_identity"]
    calls = []
    now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)

    def execute(statement):
        calls.append(statement)
        return spark.sql(statement.replace("workspace.retail_quality.quality_results", "pin_rules")
                         .replace("workspace.retail_gold.data_quality_kpi", "pin_kpi")
                         .replace("current_timestamp()", "TIMESTAMP '2026-12-19 12:00:00'"))

    fixture = SimpleNamespace(sql=execute)

    def check(expected=None, *, stamp=now, rule_run="run-A", duplicate=False, kpis=1, gate="PASSED",
              severity="warning", errors=0, status="FAIL", rule_time=None):
        spark.createDataFrame([
            ("QR001", rule_run, "PASS", "critical", 10, stamp),
            ("QR001" if duplicate else "QR002", rule_run, status, severity, 10, rule_time or stamp)
        ], "rule_id string, run_id string, status string, severity string, total_records long, "
           "evaluated_at timestamp").createOrReplaceTempView("pin_rules")
        spark.createDataFrame([("run-A", gate, stamp, 2, 1, 1-errors, errors, 50.0)] * kpis,
            "evaluation_run_id string, quality_gate_status string, evaluated_at timestamp, total_rules long, "
            "total_passed long, total_failed long, total_errors long, overall_pass_rate_pct double"
        ).createOrReplaceTempView("pin_kpi")
        calls.clear()
        if expected:
            assert identify(fixture, "workspace") == expected
        else:
            with pytest.raises(RuntimeError, match="quality generation"):
                identify(fixture, "workspace")
        assert len(calls) == 1

    try:
        with pytest.raises(ValueError, match="catalog"):
            identify(fixture, "workspace.other")
        assert not calls
        check(("run-A", "PASSED"), stamp=now - timedelta(hours=48))
        check(("run-A", "FAILED"), gate="FAILED", errors=1, status="ERROR")
        check(rule_run="run-B")  # Notebook 03 has written new rules, but the KPI is still from A.
        check(rule_time=now - timedelta(seconds=1))
        check(stamp=now - timedelta(hours=48, microseconds=1))
        check(stamp=now + timedelta(microseconds=1))
        check(kpis=2)
        check(kpis=0)
        check(gate="PENDING")
        check(duplicate=True)
        check(errors=1, status="ERROR")
        check(errors=1, gate="FAILED")
        check(severity="critical")
    finally:
        spark.catalog.dropTempView("pin_rules")
        spark.catalog.dropTempView("pin_kpi")


@pytest.mark.parametrize("population", [0, 1, 504])
def test_operational_references_match_real_bounded_tools(spark, monkeypatch, population):
    # Include a recent low score outside the event view's top 500, and a
    # newer GenAI run that must not enter the five historical run replies.
    policy = load("retail_score_contract.py", {"output_queries"})
    calls = []

    def execute(statement):
        calls.append(statement)
        return spark.sql(statement.replace("workspace.retail_monitoring.pipeline_runs", "agent_runs_fixture"))

    monkeypatch.setenv("TZ", "America/Chicago")
    time.tzset()
    at = datetime.now(timezone.utc)
    try:
        spark.createDataFrame([
            (f"C{i:07d}", i / 1000, int(i > 0), 0.1, at - timedelta(minutes=i), "scored")
            for i in range(population + 1)
        ], "customer_id string, anomaly_score_raw double, is_anomaly int, churn_probability double, "
           "scored_at timestamp, scoring_run_id string").createOrReplaceTempView("pinned_anomaly_scores")
        spark.sql(policy["output_queries"]("pinned_anomaly_scores")["anomaly_events"]
                  ).createOrReplaceTempView("pinned_anomaly_events")
        spark.createDataFrame([
            (str(i), "05_genai_agent" if i == 0 else "03_data_quality_checks", "quality",
             "FAILED" if i == 1 else "SUCCEEDED", at - timedelta(seconds=i)) for i in range(7)
        ], "run_id string, notebook string, layer string, status string, end_time timestamp"
        ).createOrReplaceTempView("agent_runs_fixture")
        adapter = SimpleNamespace(sql=execute)
        ref = CONTRACT["operational_reference_evidence"](adapter, "workspace")
        assert len(calls) == 2
        assert ref["anomaly_count"] == population
        expected = {0: [], 1: ["C0000001"], 504: ["C0000005", "C0000006", "C0000007"]}
        assert [r["entity_id"] for r in ref["alerts"]] == expected[population]
        assert [r["run_id"] for r in ref["recent"]] == ["1", "2", "3", "4", "5"]
        assert ref["recent"][0]["end_time"] == at - timedelta(seconds=1)
        scope = load("05_genai_agent.py", {"AlertTool", "AnomalyAgent", "OperationsAgent", "verified_response"},
                     CAT="workspace", spark=adapter, math=math)
        scope["TOOLS"] = {"alert": scope["AlertTool"](),
                          "metric": SimpleNamespace(get=lambda _: {"status": "OK", "value": population})}
        for category, agent in [("anomaly", "AnomalyAgent"), ("operations", "OperationsAgent")]:
            case = next(c for c in CONTRACT["EVALUATION_CASES"] if c[0] == category)
            status, response, evidence = scope[agent]().handle(case[1])
            answer = dict(tool=category, response=response, status=status, evidence=evidence)
            assert scope["verified_response"](case, answer, ref)
            if category == "anomaly" and population:
                evidence["alerts"][0]["entity_id"] = "C0009999"
                answer["response"] = response.replace(ref["alerts"][0]["entity_id"], "C0009999")
            elif category == "operations":
                evidence["recent"][0]["status"] = "SUCCEEDED"
                answer["response"] = response.replace("FAILED", "SUCCEEDED")
            else:
                answer["response"] = "Anomalous customers: 01"
            assert not scope["verified_response"](case, answer, ref)
    finally:
        for name in ["pinned_anomaly_scores", "pinned_anomaly_events", "agent_runs_fixture"]:
            spark.catalog.dropTempView(name)
        monkeypatch.undo()
        time.tzset()


@pytest.mark.parametrize("corruption", [None, "duplicate", "missing", "negative", "missing_date", "unsupported_channel", "future"])
def test_actual_cancelled_order_metric_requires_complete_canonical_daily_totals(spark, corruption):
    today = spark.sql("SELECT current_date() AS today").first().today
    rows = [(today, "web", 0), (today, "store", 4), (today - timedelta(days=60), "web", 2)]
    if corruption is not None:
        rows.append({
            "duplicate": (today, "store", 4),
            "missing": (today, "mobile", None),
            "negative": (today, "mobile", -1),
            "missing_date": (None, "mobile", 1),
            "unsupported_channel": (today, "wholesale", 1),
            "future": (today + timedelta(days=1), "mobile", 1),
        }[corruption])
    spark.createDataFrame(rows, "order_date date, channel string, cancelled_orders long").createTempView("agent_sales_fixture")
    try:
        result = metric_tool(spark).get("cancelled_orders")
        if corruption is None:
            assert result == {"status": "OK", "metric": "cancelled_orders", "value": 6}
        else:
            assert result["status"] == "UNAVAILABLE" and "value" not in result
    finally:
        spark.catalog.dropTempView("agent_sales_fixture")
