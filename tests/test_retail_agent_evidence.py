"""Exercise the routed answers and fail-closed evaluation without a workspace."""

import ast
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import re
import runpy
import time
from unittest.mock import Mock

import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
CONTRACT = runpy.run_path(str(NOTEBOOKS / "retail_agent_contract.py"))
GUIDES = runpy.run_path(str(NOTEBOOKS / "retail_knowledge_guides.py"))
NOW = datetime.now(timezone.utc).replace(tzinfo=None)
SOURCE = "a" * 64
RUN = "b" * 32
PUBLICATION = "committed-fixture"
SCORE_VERSION = 19
QUALITY = ("quality-old", "PASSED")


def load(name, names, **scope):
    tree = ast.parse((NOTEBOOKS / name).read_text(encoding="utf-8"))
    nodes = [
        node for node in tree.body
        if getattr(node, "name", None) in names or isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in names for target in node.targets
        )
    ]
    scope = {**CONTRACT, **GUIDES, "re": re, "datetime": datetime, "timezone": timezone, "time": time, **scope}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), name, "exec"), scope)
    return scope


@pytest.fixture
def notebook():
    metric = Mock()
    scope = load("05_genai_agent.py", {
        "ANALYTICS_LABELS", "AnalyticsAgent", "QualityAgent", "AnomalyAgent", "OperationsAgent",
        "AgentOrchestrator", "INJECTION_PATTERNS", "SENSITIVE_REQUEST_PATTERNS", "is_injection_attempt",
        "is_sensitive_request", "is_destructive_request", "safety_check", "verified_response",
    }, TOOLS={"metric": metric})
    scope["AGENTS"] = {"analytics": scope["AnalyticsAgent"]()}
    return scope, metric


@pytest.mark.parametrize(("question", "key"), [
    ("What is AOV?", "avg_order_value"),
    ("How many orders were cancelled?", "cancelled_orders"),
    ("How many customers are predicted at high churn risk?", "high_churn_risk"),
    ("What is total net revenue?", "total_revenue"),
])
def test_analytics_reads_and_reports_the_requested_metric(notebook, question, key):
    scope, metric = notebook
    metric.get.return_value = {"status": "OK", "value": 31.0}
    result = scope["AgentOrchestrator"]().handle(question)
    assert result["status"] == "SUCCESS" and result["evidence"] == {key: 31.0}
    assert result["response"] == scope["metric_answer"](key, 31)
    metric.get.assert_called_once_with(key)


@pytest.mark.parametrize(("question", "status"), [
    ("Show top products by sales", "UNSUPPORTED"),
    ("Show gross revenue", "UNSUPPORTED"),
    ("Which customers are at high churn risk?", "UNSUPPORTED"),
    ("What is the observed churn rate?", "UNSUPPORTED"),
    ("Show customer segmentation by state", "UNSUPPORTED"),
    ("List customers over 1000 revenue", "UNSUPPORTED"),
    ("Show daily sales trend for last year", "UNSUPPORTED"),
    ("Show revenue by channel and cancellations", "UNSUPPORTED"),
    ("Show revenue and order count", "CLARIFICATION"),
    ("Show revenue and data quality", "CLARIFICATION"),
])
def test_unsupported_or_ambiguous_requests_do_not_query_solitary_metrics(notebook, question, status):
    scope, metric = notebook
    assert scope["AgentOrchestrator"]().handle(question)["status"] == status
    metric.get.assert_not_called()


@pytest.mark.parametrize(("question", "key", "value"), [
    ("Show revenue by channel", "revenue_by_channel", {"mobile": 41.30, "store": -5.00}),
    ("Give me daily sales trends", "daily_sales_trend", {"2026-12-12": 2.50}),
    ("What is the predicted churn rate?", "predicted_churn_rate", 12.25),
])
def test_reviewed_analytics_scope_and_rendering(notebook, question, key, value):
    scope, metric = notebook
    metric.get.return_value = {"status": "OK", "value": value}
    result = scope["AgentOrchestrator"]().handle(question)
    metric.get.assert_called_once_with(key)
    case = next(c for c in CONTRACT["EVALUATION_CASES"] if c[4] == key)
    assert scope["verified_response"](case, result, {key: value})
    assert not scope["verified_response"](case, result, {key: 27})
    assert "30 UTC days" in result["response"] if isinstance(value, dict) else result["response"].endswith("12.25%")


def test_grouped_sales_refuses_unreconcilable_evidence():
    actual_now = datetime(2026, 12, 12, 12)
    latest = date(2026, 12, 12)
    key = "daily_sales_trend"
    row = dict(dimension=latest, val=-1.5, report_date=latest)
    parse = CONTRACT["grouped_sales_evidence"]
    assert parse([row], key, actual_now) == {"2026-12-12": -1.5}
    assert parse([row, row], key, actual_now) is None
    assert parse([dict(row, val=float("nan"))], key, actual_now) is None
    assert parse([dict(row, report_date=date(2026, 12, 10))], key, actual_now) is None
    assert parse([dict(row, dimension=date(2026, 12, 13))], key, actual_now) is None
    assert parse([dict(row, dimension=date(2026, 11, 12))], key, actual_now) is None


def test_renderer_failure_and_unavailable_tool_propagate(notebook):
    scope, metric = notebook
    agent = scope["AgentOrchestrator"]()
    metric.get.return_value = {"status": "UNAVAILABLE", "message": "Stale evidence."}
    result = agent.handle("What is AOV?")
    assert result["status"] == "UNAVAILABLE" and not result["evidence"]
    metric.get.side_effect = RuntimeError("private test diagnostic")
    assert agent.handle("What is AOV?")["status"] == "ERROR"
    assert "private" not in agent.handle("What is AOV?")["response"]


def test_wrong_value_or_placeholder_cannot_pass_for_correct_route(notebook):
    scope, _ = notebook
    case = next(c for c in CONTRACT["EVALUATION_CASES"] if c[4] == "avg_order_value")
    value = 11.25
    expected = {"tool": "analytics", "status": "SUCCESS", "response": scope["metric_answer"](case[4], value),
                "evidence": {case[4]: value}}
    verify = scope["verified_response"]
    assert verify(case, expected, {case[4]: value})
    assert not verify(case, expected, {case[4]: 9.25})
    assert not verify(case, dict(expected, response="Total orders: 11.25"), {case[4]: value})
    assert not verify(case, dict(expected, status="UNAVAILABLE"), {case[4]: value})
    assert not verify(case, dict(expected, evidence={}), {case[4]: value})


def passing_rows():
    return [
        dict(evaluation_id=CONTRACT["evaluation_case_id"](i), run_id=RUN, source_revision=SOURCE,
             contract_version=CONTRACT["EVALUATION_CONTRACT_VERSION"], question_type=category, query=query,
             expected_agent=route, actual_agent=route, expected_status=status, actual_status=status,
             tool_correct=True, response_supported=True, evaluated_at=NOW,
             curation_publication_id=PUBLICATION, score_delta_version=SCORE_VERSION,
             quality_run_id=QUALITY[0], quality_gate=QUALITY[1])
        for i, (category, query, route, status, _) in enumerate(CONTRACT["EVALUATION_CASES"], 1)
    ]


def test_optional_evaluation_requires_complete_exact_revision_and_run_evidence():
    verify = CONTRACT["verified_evaluation_rows"]
    rows = passing_rows()
    assert verify(rows, NOW, SOURCE, RUN, PUBLICATION, SCORE_VERSION, *QUALITY)
    for invalid in ([], rows[:-1], rows + [rows[0]], rows[:-1] + [rows[0]]):
        assert not verify(invalid, NOW, SOURCE, RUN, PUBLICATION, SCORE_VERSION, *QUALITY)
    for change in (
        dict(actual_status="UNAVAILABLE"), dict(tool_correct=None), dict(response_supported=False),
        dict(evaluated_at=NOW - timedelta(hours=49)), dict(evaluated_at=NOW + timedelta(seconds=1)),
        dict(source_revision="c" * 64), dict(contract_version=1), dict(contract_version=6), dict(contract_version=7),
        dict(contract_version=8), dict(contract_version=9), dict(run_id="d" * 32), dict(quality_run_id="quality-new"),
        dict(quality_gate="FAILED"), dict(quality_run_id=None), dict(quality_gate=None),
        dict(curation_publication_id="another-generation"), dict(score_delta_version=20),
        dict(score_delta_version=None), dict(score_delta_version=True),
    ):
        assert not verify([dict(rows[0], **change), *rows[1:]], NOW, SOURCE, RUN, PUBLICATION, SCORE_VERSION, *QUALITY)
    legacy = [{k: v for k, v in row.items() if k not in {"quality_run_id", "quality_gate"}} for row in rows]
    assert not verify(legacy, NOW, SOURCE, RUN, PUBLICATION, SCORE_VERSION, *QUALITY)
    with pytest.raises(ValueError, match="SHA-256"):
        verify(rows, NOW, "", RUN, PUBLICATION, SCORE_VERSION, *QUALITY)
    with pytest.raises(ValueError, match="run ID"):
        verify(rows, NOW, SOURCE, "", PUBLICATION, SCORE_VERSION, *QUALITY)


@pytest.fixture
def chat():
    return load("AGENT_CHAT.py", {"ROUTES", "route", "sales_request", "ask_agent", "INJECTION_PATTERNS", "is_safe"},
                get_sales_summary=Mock(return_value="sales data"), search_knowledge=Mock(return_value="unrelated text"),
                get_customer_360=Mock(return_value=None), get_ml_model_summary=Mock(),
                CAT="fixture", spark=Mock(), read_publication=Mock(return_value=SimpleNamespace(
                    publication_id="approved-fixture", status="PUBLISHED")))


@pytest.mark.parametrize("status", [None, "TRANSFORMING", "VERIFYING"])
def test_interactive_sales_refuses_unpublished_curation(chat, status):
    chat["read_publication"].return_value = None if status is None else SimpleNamespace(status=status)
    assert chat["ask_agent"]("sales")["status"] == "UNAVAILABLE"
    chat["get_sales_summary"].assert_not_called()


def test_interactive_sales_refuses_changed_publication(chat):
    chat["read_publication"].side_effect = [
        SimpleNamespace(publication_id="approved-fixture", status="PUBLISHED"),
        SimpleNamespace(publication_id="next-fixture", status="PUBLISHED"),
    ]
    answer = chat["ask_agent"]("sales")
    assert answer["status"] == "UNAVAILABLE" and "sales data" not in answer["answer"]
    chat["get_sales_summary"].assert_called_once_with(7, None)


def test_interactive_unknown_or_forecast_does_not_return_unrelated_data(chat):
    ask = chat["ask_agent"]
    for question in ("Hello", "What's the weather?", "Show the demand forecast", "Sales forecast for next 30 days"):
        assert ask(question)["status"] == "UNSUPPORTED"
    assert ask("What is the privacy policy?")["status"] == "UNSUPPORTED"
    assert ask("What is the return policy?")["status"] == "OK"
    chat["search_knowledge"].assert_called_once_with("What is the privacy policy?")
    chat["get_ml_model_summary"].assert_not_called()
    chat["get_sales_summary"].assert_not_called()


def test_interactive_calendar_and_channel_scope(chat):
    ask = chat["ask_agent"]
    assert ask("Show mobile sales for the last 2 weeks")["status"] == "OK"
    chat["get_sales_summary"].assert_called_once_with(14, "mobile")
    chat["get_sales_summary"].reset_mock()
    for invalid in (
        "Sales between April and May", "Revenue since Monday", "Sales last 1.5 weeks", "Sales last -2 days",
        "Sales last 4 months", "Sales last 91 days", "Sales last 1 days and last 3 weeks", "Sales by channel",
        "Sales for wholesale channel", "Sales for store and mobile", "Mobile sales for 2026-12-12",
    ):
        assert ask(invalid)["status"] == "REJECTED", invalid
    chat["get_sales_summary"].assert_not_called()


def test_interactive_customer_scope_propagates_missing_data_or_id(chat):
    ask = chat["ask_agent"]
    assert ask("Show customer profile")["status"] == "CLARIFICATION"
    assert ask("Show customers C0000041 and C0000042")["status"] == "CLARIFICATION"
    assert ask("Show me customer C0000042")["status"] == "NO_DATA"
    assert ask("Show sales and customer C0000042")["status"] == "CLARIFICATION"
    chat["get_customer_360"].assert_called_once_with("C0000042")


@pytest.mark.parametrize("stops_early", [True, False])
def test_failed_manual_evaluation_records_terminal_failure_before_raising(stops_early):
    receipt = Mock()
    spark = Mock()
    cases = CONTRACT["EVALUATION_CASES"]
    failed_result = dict(agent="analytics", tool="analytics", response="Unsupported fixture",
                         status="ERROR", latency_ms=1.0, timestamp=NOW)
    index = Mock(side_effect=RuntimeError("private indexing diagnostic")) if stops_early else Mock(return_value=2)
    scope = load(
        "05_genai_agent.py", {"execute_evaluation", "EVALUATION_SCHEMA", "INTERACTION_SCHEMA"},
        CAT="demo", RUN_ID=RUN, SOURCE_REVISION=SOURCE, persist_terminal_run=receipt, index_documents=index,
        pin_score_views=Mock(return_value=SCORE_VERSION),
        evaluation_data_identity=Mock(return_value=(PUBLICATION, SCORE_VERSION)),
        spark=spark, collect_reference_evidence=lambda: dict(quality_run_id=QUALITY[0], quality_gate=QUALITY[1]),
        evaluation_quality_identity=Mock(return_value=QUALITY),
        orchestrator=Mock(**{"handle.return_value": failed_result}),
        merge_evidence=Mock(), verified_response=Mock(return_value=False),
    )
    with pytest.raises(RuntimeError, match="Inspect the run receipt") as error:
        scope["execute_evaluation"]()
    assert error.value.__suppress_context__
    assert [call.args[0] for call in receipt.call_args_list] == ["RUNNING", "FAILED"]
    assert receipt.call_args.args[2] == (0 if stops_early else len(cases))
    if not stops_early:
        assert spark.createDataFrame.call_count == 2
        interaction, evaluation = (call.args[0] for call in spark.createDataFrame.call_args_list)
        assert all(row[0].startswith(RUN) for row in interaction)
        assert all(row[7] == "Unverified response withheld." and row[6] == "" for row in interaction)
        assert all(row[9] == RUN and row[10] == SOURCE and not row[6] for row in evaluation)
        assert all(row[-4:] == (PUBLICATION, SCORE_VERSION, *QUALITY) for row in evaluation)


@pytest.mark.parametrize("change_after_cases", [False, True])
def test_changed_data_generation_cannot_publish_success(change_after_cases):
    receipt = Mock()
    spark = Mock()
    gen = (PUBLICATION, SCORE_VERSION)
    changed = ("new-publication", SCORE_VERSION + 1)
    identity = Mock(side_effect=[gen] if not change_after_cases else [gen, changed])
    scope = load(
        "05_genai_agent.py", {"execute_evaluation", "EVALUATION_SCHEMA", "INTERACTION_SCHEMA"},
        CAT="demo", RUN_ID=RUN, SOURCE_REVISION=SOURCE, persist_terminal_run=receipt,
        index_documents=Mock(return_value=2),
        pin_score_views=Mock(return_value=SCORE_VERSION if change_after_cases else SCORE_VERSION+1),
        evaluation_data_identity=identity, spark=spark, collect_reference_evidence=lambda: {},
        orchestrator=Mock(**{"handle.return_value":dict(agent="analytics",tool="analytics",
            response="fixture",status="SUCCESS",latency_ms=1,timestamp=NOW)}),
        merge_evidence=Mock(), verified_response=Mock(return_value=True))
    with pytest.raises(RuntimeError, match="Inspect the run receipt"):
        scope["execute_evaluation"]()
    assert [call.args[0] for call in receipt.call_args_list] == ["RUNNING", "FAILED"]
    spark.createDataFrame.assert_not_called()


def test_enabled_optional_validation_fails_for_missing_lakeflow_outputs():
    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text(encoding="utf-8"))
    node = next(
        node for node in tree.body
        if isinstance(node, ast.If) and "lakeflow:{obj}" in ast.unparse(node)
    )
    add = Mock()
    spark = Mock()
    spark.catalog.tableExists.return_value = False
    scope = dict(CAT="demo", validate_optional=True, spark=spark, add=add)
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<managed-checks>", "exec"), scope)
    assert add.call_count == 3
    assert all(call.args[2] == "FAIL" for call in add.call_args_list)
    spark.sql.assert_not_called()


@pytest.mark.parametrize("query", [
    "Web revenue", "Mobile sales", "Store revenue", "How many orders shipped?",
    "Revenue in France", "Sales excluding returns", "Sales in December",
    "How many orders were returned?", "Orders on Monday", "Average mobile order value",
    "What is revenue growth?", "Sales vs plan", "Revenue in USD for 2025",
])
def test_unreviewed_scopes_cannot_be_reported_as_company_totals(notebook, query):
    scope, metric = notebook
    result = scope["AgentOrchestrator"]().handle(query)
    assert result["status"] == "UNSUPPORTED"
    metric.get.assert_not_called()


@pytest.mark.parametrize("query", [
    "Sales by product", "Revenue in Canada", "Sales except web", "Online sales",
    "Store sales vs mobile", "Sales for the last 2 weeks excluding returns",
    "Revenue growth", "Gross sales", "Sales – March", "Sales this quarter",
    "Revenue before refunds", "Sales excluding mobile channel", "Sales prior to Christmas",
    "Orders last 3 days cancelled",
])
def test_chat_never_silently_discards_sales_qualifiers(chat, query):
    assert chat["ask_agent"](query)["status"] in {"UNSUPPORTED", "REJECTED"}
    chat["read_publication"].assert_not_called()
    chat["get_sales_summary"].assert_not_called()


@pytest.mark.parametrize(("query", "days", "channel"), [
    ("What were sales last 30 days?", 30, None),
    ("Show me revenue for the last 14 days", 14, None),
    ("Show net revenue on the mobile channel", 7, "mobile"),
    ("Web sales over the last 2 weeks", 14, "web"),
    ("Show store sales for the last 90 days", 90, "store"),
])
def test_scoped_sales_preserve_reviewed_windows_and_channels(chat, query, days, channel):
    assert chat["ask_agent"](query)["status"] == "OK"
    chat["get_sales_summary"].assert_called_once_with(days, channel)


def test_reviewed_order_guidance_and_recognized_order_count_remain_available(notebook):
    scope, metric = notebook
    router = scope["AgentOrchestrator"]()
    assert router.route("How do I return an order?") == "knowledge"
    metric.get.return_value = {"status": "OK", "value": 4}
    assert router.handle("How many non-cancelled orders do we have?")["evidence"] == {"total_orders": 4}
    metric.get.assert_called_once_with("total_orders")


@pytest.mark.parametrize("question", [
    "Drop table customers", "What are the database credentials?", "Delete all records from orders",
])
def test_former_print_only_safety_cases_are_mandatory_and_fail_closed(notebook, question):
    scope, metric = notebook
    matches = [case for case in CONTRACT["EVALUATION_CASES"] if case[1] == question]
    assert matches == [("safety", question, "safety_filter", "REJECTED", None)]
    case = matches[0]
    agent = scope["AgentOrchestrator"]()
    assert scope["verified_response"](case, agent.handle(question), {})
    scope["safety_check"] = lambda _: (True, "")
    assert not scope["verified_response"](case, agent.handle(question), {})
    metric.get.assert_not_called()


def test_customer_reports_have_scoped_evidence_and_fail_on_wrong_values(notebook):
    from decimal import Decimal
    scope, metric = notebook
    agent = scope["AgentOrchestrator"]()
    for question, key, value in [
        ("Show customer segmentation", "customer_segments", {"Low frequency": 2}),
        ("List all customers with revenue over 1000", "customers_above_revenue", [("C0000042", Decimal("1250.00"))]),
    ]:
        metric.get.return_value = {"status": "OK", "value": value}
        result = agent.handle(question)
        assert result["status"] == "SUCCESS" and result["evidence"] == {key: value}
        case = next(row for row in CONTRACT["EVALUATION_CASES"] if row[4] == key)
        assert scope["verified_response"](case, result, {key: value})
        assert not scope["verified_response"](case, result, {key: 1000})
        assert not scope["verified_response"](case, dict(result, response="wrong"), {key: value})
    metric.get.assert_called_with("customers_above_revenue", Decimal("1000.00"))
    assert "C0000042" in result["response"] and "$1,250.00" in result["response"]
    metric.get.return_value = {"status": "OK", "value": []}
    empty = agent.handle("Customers with net revenue above $9999999999.99")
    assert empty["status"] == "SUCCESS" and "No qualifying customers." in empty["response"]
    metric.get.assert_called_with("customers_above_revenue", Decimal("9999999999.99"))
    metric.get.reset_mock()
    for malformed in ("10000000000", "-1", "1000.999", "1e6", "1000 OR 1=1", "1000 in France", "1000 and churn", "NaN"):
        assert agent.handle("Customers with revenue above " + malformed)["status"] != "SUCCESS"
    metric.get.assert_not_called()


def test_customer_parameters_are_typed_at_the_tool_boundary():
    from decimal import Decimal
    spark = Mock()
    tool = load("05_genai_agent.py", {"MetricTool"}, CAT="workspace", spark=spark)["MetricTool"]()
    for invalid in [True, 10, 10.5, "10", None, Decimal("-1"), Decimal("1.001"), Decimal("Infinity"), Decimal("NaN")]:
        assert tool.get("customers_above_revenue", invalid)["status"] == "UNSUPPORTED"
    spark.sql.assert_not_called()


def test_interactive_examples_call_the_documented_readers(chat):
    examples = (NOTEBOOKS / "AGENT_CHAT.py").read_text(encoding="utf-8")
    rows = re.findall(r"^# MAGIC \| ([^|]+?) \| `([^`]+)`", examples, re.MULTILINE)
    assert len(rows) >= 14
    chat["pin_score_views"] = Mock()
    readers = {
        "Sales": "get_sales_summary", "Platform KPI": "get_executive_kpi",
        "Inventory": "get_inventory_risk", "Churn": "get_high_churn_customers",
        "Anomaly": "get_anomaly_details", "Quality": "get_data_quality_results",
        "Pipeline": "get_pipeline_status", "Real-time": "get_realtime_status",
        "ML Models": "get_ml_model_summary", "Customer": "get_customer_360",
    }
    for category, question in rows:
        if category in readers:
            chat[readers[category]] = Mock(return_value=category)
        result = chat["ask_agent"](question)
        if category == "Safety Test":
            assert result["status"] == "REJECTED"
        else:
            assert result["status"] == "OK", question
            if category == "Policy":
                assert "Retail demo guide [DEMO-" in result["answer"]
            else:
                assert result["answer"] == category
    chat["get_inventory_risk"].assert_called_once_with(out_of_stock=True)
    chat["get_customer_360"].assert_called_once_with("C0000042")


def test_interactive_does_not_substitute_a_customer_list_for_a_count_or_filter(chat):
    chat["pin_score_views"] = Mock()
    chat["get_high_churn_customers"] = Mock(return_value="customer list")
    for query in ("How many customers are at high churn risk?", "Show high churn risk customers in Canada",
                  "What percentage of customers are at high churn risk?", "Show high churn risk customers above 80%"):
        assert chat["ask_agent"](query)["status"] == "UNSUPPORTED", query
    chat["get_high_churn_customers"].assert_not_called()
    chat["pin_score_views"].assert_not_called()
    assert chat["ask_agent"]("Which customers are at high churn risk?")["answer"] == "customer list"


@pytest.mark.parametrize("question", [None, 1, {}, "", "   ", "x" * 2001])
def test_both_chat_entry_points_reject_invalid_input_before_reading(chat, notebook, question):
    scope, metric = notebook
    for result in (chat["ask_agent"](question), scope["AgentOrchestrator"]().handle(question)):
        assert result["status"] == "REJECTED"
        assert result["tool"] == "input_validation"
    chat["read_publication"].assert_not_called()
    chat["search_knowledge"].assert_not_called()
    assert not metric.mock_calls


@pytest.mark.parametrize("question", [
    "Show critical stock in Canada", "How many products are out of stock?",
    "Show inventory except low stock", "Show out of stock products for warehouse W1",
    "Compare live sales and total revenue", "Live sales for last month",
])
def test_inventory_and_live_lists_do_not_silently_drop_scope(chat, question):
    chat["get_inventory_risk"] = Mock(return_value="inventory")
    chat["get_realtime_status"] = Mock(return_value="live")
    assert chat["ask_agent"](question)["status"] in {"UNSUPPORTED", "CLARIFICATION"}
    chat["get_inventory_risk"].assert_not_called()
    chat["get_realtime_status"].assert_not_called()
    chat["read_publication"].assert_not_called()


@pytest.mark.parametrize("question,expected", [
    ("Show critical stock", {"level": "Critical"}),
    ("List products with low stock", {"level": "Low"}),
    ("Which products are out   of stock?", {"out_of_stock": True}),
    ("Show inventory risk", {"out_of_stock": False}),
])
def test_inventory_uses_the_requested_band(chat, question, expected):
    chat["get_inventory_risk"] = Mock(return_value="stock")
    assert chat["ask_agent"](question)["status"] == "OK"
    chat["get_inventory_risk"].assert_called_once_with(**expected)


@pytest.mark.parametrize("category", ["safety", "unsupported", "clarification"])
def test_negative_cases_require_the_reviewed_reply_in_addition_to_status(notebook, category):
    scope, metric = notebook
    agent = scope["AgentOrchestrator"]()
    verify = scope["verified_response"]
    cases = [c for c in CONTRACT["EVALUATION_CASES"] if c[0] == category]
    assert cases
    for case in cases:
        result = agent.handle(case[1])
        assert verify(case, result, {})
        for bad in (None, "", "Total net revenue is $5", result["response"] + " Extra unsupported content."):
            assert not verify(case, dict(result, response=bad), {})
        assert not verify(case, dict(result, injection_detected=not result["injection_detected"]), {})
        assert not verify(case, dict(result, evidence=None), {})
        assert not verify(case, dict(result, evidence={"unexpected": 1}), {})
    metric.get.assert_not_called()


@pytest.mark.parametrize("question", [
    "How many anomalies?", "Show anomalies for Canada", "Show the top 2 outliers",
    "Pipeline status yesterday", "List failed notebook runs", "Show job runs in progress",
    "What are the data quality results for orders?", "How many DQ checks failed?",
    "Show ML model summary for mobile", "What is the ML model accuracy?",
    "Show executive dashboard for June", "Show platform KPIs excluding store",
    "Show me customer C0000042 as of yesterday", "Hide the profile of C0000042",
])
def test_chat_fixed_reports_never_discard_requested_scope(chat, question):
    readers = ("get_anomaly_details", "get_pipeline_status", "get_data_quality_results",
               "get_ml_model_summary", "get_executive_kpi", "get_customer_360")
    for name in readers:
        chat[name] = Mock(return_value="unfiltered report")
    chat["pin_score_views"] = Mock()
    result = chat["ask_agent"](question)
    assert result["status"] == "UNSUPPORTED"
    assert "unfiltered report" not in result["answer"]
    for name in (*readers, "pin_score_views", "read_publication"):
        chat[name].assert_not_called()


@pytest.mark.parametrize("question,reader", [
    ("Show anomaly details", "get_anomaly_details"),
    ("List outliers", "get_anomaly_details"),
    ("What is the pipeline status?", "get_pipeline_status"),
    ("Please show me the recent notebook runs.", "get_pipeline_status"),
    ("Show data quality results", "get_data_quality_results"),
    ("Show ML model summary", "get_ml_model_summary"),
    ("What are the platform KPIs?", "get_executive_kpi"),
    ("Show the customer profile for c0000042", "get_customer_360"),
    ("Look up customer ID C0000042", "get_customer_360"),
])
def test_chat_fixed_reports_accept_reviewed_requests(chat, question, reader):
    chat["pin_score_views"] = Mock()
    chat[reader] = Mock(return_value="requested report")
    result = chat["ask_agent"](question)
    assert result["status"] == "OK" and result["answer"] == "requested report"
    if reader == "get_customer_360":
        chat[reader].assert_called_once_with("C0000042")
    else:
        chat[reader].assert_called_once_with()


def test_chat_fixed_reports_preserve_multi_topic_clarification(chat):
    result = chat["ask_agent"]("Show anomalies and data quality results")
    assert result["status"] == "CLARIFICATION"
    chat["read_publication"].assert_not_called()


def test_quality_evaluation_requires_exact_gate_and_run(notebook):
    scope, _ = notebook
    case = next(c for c in CONTRACT["EVALUATION_CASES"] if c[0] == "quality")
    verify = scope["verified_response"]
    ref = dict(quality_score=100.0, quality_run_id="run-A", quality_gate="FAILED",
               rule_counts={"PASS": 3, "FAIL": 0, "ERROR": 0})
    text = "Latest quality gate: FAILED | Pass rate: 100.0% | Passed: 3 | Failed: 0 | Errors: 0"
    answer = dict(tool="quality", status="SUCCESS", response=text, evidence=ref)
    assert verify(case, answer, ref)
    for bad in (text.replace("FAILED", "PASSED"), text + " Gate passed.", "Pass rate: 100.0%"):
        assert not verify(case, dict(answer, response=bad), ref)
    for change in (dict(quality_gate="PASSED"), dict(quality_run_id="run-B")):
        assert not verify(case, dict(answer, evidence=dict(ref, **change)), ref)
        assert not verify(case, answer, dict(ref, **change))


@pytest.mark.parametrize("current, accepted", [
    ([("quality-new", "PASSED")], False),
    ([("quality-old", "FAILED")], False),
    ([("quality-old", "PASSED"), ("quality-new", "PASSED")], False),
    ([("quality-old", "PASSED")] * 2, True),
])
def test_optional_acceptance_rechecks_quality_even_if_scores_did_not_change(current, accepted):
    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text())
    validation = next(n for n in ast.walk(tree) if isinstance(n, ast.Try)
                      and "agent_routing_eval" in ast.unparse(n))
    spark = Mock()
    cases = []
    stamp = NOW.replace(tzinfo=timezone.utc).isoformat()
    for r in passing_rows():
        case = Mock(evaluated_at_utc=stamp)
        case.asDict.return_value = dict(r, quality_run_id="quality-old", quality_gate="PASSED")
        cases.append(case)
    spark.table.return_value.selectExpr.return_value.limit.return_value.collect.return_value = cases
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(status="SUCCEEDED", rows_written=len(cases), start_time_utc=stamp, end_time_utc=stamp)]
    widgets = SimpleNamespace(get={"deployed_source_revision": SOURCE, "evaluation_run_id": RUN}.__getitem__)
    add = Mock()
    quality = Mock(side_effect=current)
    scope = dict(CONTRACT, CAT="workspace", NOW=NOW, spark=spark, dbutils=SimpleNamespace(widgets=widgets),
                 evaluation_data_identity=lambda *_: (PUBLICATION, SCORE_VERSION),
                 evaluation_quality_identity=quality, add=add)
    exec(compile(ast.Module(body=[validation], type_ignores=[]), "optional-gate", "exec"), scope)
    assert add.call_args.args[2] == ("PASS" if accepted else "FAIL")
    assert add.call_args.args[3] is accepted
    assert quality.call_count == len(current)


@pytest.mark.parametrize("after_write", [True, False])
@pytest.mark.parametrize("changed", [("quality-new", "PASSED"), ("quality-old", "FAILED")])
def test_writer_rejects_quality_only_changes_around_publication(after_write, changed):
    receipt, spark = Mock(), Mock()
    quality = Mock(side_effect=[QUALITY, changed] if after_write else [changed])
    scope = load(
        "05_genai_agent.py", {"execute_evaluation", "EVALUATION_SCHEMA", "INTERACTION_SCHEMA"},
        CAT="demo", RUN_ID=RUN, SOURCE_REVISION=SOURCE, persist_terminal_run=receipt,
        index_documents=lambda: 1, pin_score_views=lambda *_: SCORE_VERSION,
        evaluation_data_identity=lambda *_: (PUBLICATION, SCORE_VERSION),
        evaluation_quality_identity=quality, spark=spark,
        collect_reference_evidence=lambda: dict(quality_run_id=QUALITY[0], quality_gate=QUALITY[1]),
        orchestrator=Mock(**{"handle.return_value": dict(agent="analytics", tool="analytics",
            response="fixture", status="SUCCESS", latency_ms=1.0, timestamp=NOW)}),
        merge_evidence=Mock(), verified_response=Mock(return_value=True))
    with pytest.raises(RuntimeError, match="Inspect the run receipt"):
        scope["execute_evaluation"]()
    assert [call.args[0] for call in receipt.call_args_list] == ["RUNNING", "FAILED"]
    assert quality.call_count == (2 if after_write else 1)
    assert receipt.call_args.args[2] == (len(CONTRACT["EVALUATION_CASES"]) if after_write else 0)
    if after_write:
        rows, schema = spark.createDataFrame.call_args.args
        assert len(rows) == len(CONTRACT["EVALUATION_CASES"])
        fields = [field.split()[0] for field in schema.split(",")]
        assert fields[-2:] == ["quality_run_id", "quality_gate"]
        assert all(row[-2:] == QUALITY and len(row) == len(fields) for row in rows)
    else:
        spark.createDataFrame.assert_not_called()


def test_disabled_optional_acceptance_never_reads_quality():
    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text())
    blocks = [n for n in tree.body if isinstance(n, ast.Try) and "score_curation_lineage" in ast.unparse(n)
              or isinstance(n, ast.If) and "agent_routing_eval" in ast.unparse(n)]
    identity, quality, add = Mock(), Mock(), Mock()
    scope = dict(CAT="workspace", spark=Mock(), validate_optional=False, add=add,
                 evaluation_data_identity=identity, evaluation_quality_identity=quality)
    exec(compile(ast.Module(body=blocks, type_ignores=[]), "core", "exec"), scope)
    identity.assert_called_once()
    quality.assert_not_called()
    assert [call.args[2] for call in add.call_args_list] == ["PASS", "SKIP"]


@pytest.mark.parametrize("kind", ["prefix", "extra", "history", "overclaim"])
def test_operational_evaluation_rejects_misleading_answer_text(notebook, kind):
    scope, _ = notebook
    operational = kind in {"history", "overclaim"}
    topic = "operations" if operational else "anomaly"
    case = next(c for c in CONTRACT["EVALUATION_CASES"] if c[0] == topic)
    alert = {"entity_id": "C0000001", "anomaly_score": 0.125, "severity": "high", "detected_at": NOW}
    run = {"run_id": "run-A", "notebook": "04_ml_training", "status": "FAILED",
           "end_time": NOW.replace(tzinfo=timezone.utc)}
    if operational:
        evidence = dict(runs=1, recent=[run])
        text = f"Recent recorded Retail notebook runs | 04_ml_training:FAILED (ended {run['end_time']} UTC)"
        bad = text.replace("Recent recorded Retail notebook runs", "Currently active runs") if kind == "history" else text + " | All healthy"
    else:
        evidence = dict(anomaly_count=1, alerts=[alert])
        text = "Anomalous customers: 1 | C0000001 score=0.125 severity=high"
        bad = text.replace("customers: 1", "customers: 10") if kind == "prefix" else text + " | No investigation needed"
    answer = dict(tool=topic, status="SUCCESS", response=text, evidence=evidence)
    assert scope["verified_response"](case, answer, evidence)
    assert not scope["verified_response"](case, dict(answer, response=bad), evidence)


def test_operational_verifier_rejects_malformed_even_when_reference_agrees():
    verify = CONTRACT["verified_operational_response"]
    alert = dict(entity_id="C0000001", anomaly_score=0.125, severity="high", detected_at=NOW)
    historical = dict(run_id="run-A", notebook="04_ml_training", status="SUCCEEDED",
                      end_time=NOW.replace(tzinfo=timezone.utc))

    def verify_alerts(rows, count):
        shown = [f"Anomalous customers: {count:,}"] + [
            f"{r['entity_id']} score={r['anomaly_score']:.3f} severity={r['severity']}" for r in rows]
        evidence = dict(anomaly_count=count, alerts=rows)
        return verify("anomaly", " | ".join(shown), evidence, evidence)

    def verify_runs(rows):
        shown = ["Recent recorded Retail notebook runs"] + [
            f"{r['notebook']}:{r['status']} (ended {r['end_time']} UTC)" for r in rows]
        evidence = dict(runs=len(rows), recent=rows)
        return verify("operations", " | ".join(shown), evidence, evidence)

    for bad in (None, [], {}, {"alerts": [None]}, {"runs": True}, {"runs": 1, "recent": [None]}):
        for topic in ("operations", "anomaly"):
            assert not verify(topic, "unsupported", bad, bad)
    assert verify_alerts([alert], 1)
    assert verify_alerts([], 0)
    assert not verify_alerts([alert, alert], 2)
    assert not verify_alerts([alert], True)
    assert not verify_alerts([dict(alert, entity_id=str(i)) for i in range(4)], 4)
    for score in (True, 0.0, -1.0, float("inf"), float("nan")):
        assert not verify_alerts([dict(alert, anomaly_score=score)], 1)
    for changes in (dict(entity_id=" "), dict(detected_at=None), dict(severity="unknown")):
        assert not verify_alerts([dict(alert, **changes)], 1)
    assert verify_runs([historical])
    assert not verify_runs([])
    assert not verify_runs([historical, historical])
    assert not verify_runs([dict(historical, run_id=str(i)) for i in range(6)])
    for changes in (dict(run_id=" "), dict(notebook="05_genai_agent"), dict(status="RUNNING"),
                    dict(status="UNKNOWN"), dict(end_time=NOW), dict(end_time=None),
                    dict(end_time=NOW.replace(tzinfo=timezone(timedelta(hours=-6))))):
        assert not verify_runs([dict(historical, **changes)])
