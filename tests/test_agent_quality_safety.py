"""Offline execution of selected notebook contracts without a workspace."""
import ast
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock
import runpy
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"

def load_tools(spark):
    tree = ast.parse((ROOT / "05_genai_agent.py").read_text(encoding="utf-8"))
    nodes = [node for node in tree.body if
             isinstance(node, ast.ClassDef) and node.name in ("SQLTool", "MetricTool", "QualityAgent")
             or isinstance(node, ast.Assign) and any(
                 isinstance(target, ast.Name) and target.id == "QUALITY_SUMMARY_QUERY" for target in node.targets)]
    scope = {**runpy.run_path(str(ROOT / "retail_agent_contract.py")),
             "CAT": "workspace", "spark": spark, "datetime": datetime, "timezone": timezone}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<agent-tools>", "exec"), scope)
    return scope

def test_sql_tool_executes_only_exact_reviewed_query():
    calls = []
    class Query:
        def limit(self, value):
            assert value == 101
            return self
        def collect(self):
            return [SimpleNamespace(asDict=lambda: dict(table_name="orders", result_status="PASS",
                                                       rules=1, evaluation_run_id="run-A", invalid_ids=0, blocking_rules=0))]
    def sql(query):
        calls.append(query)
        return Query()
    scope = load_tools(SimpleNamespace(sql=sql))
    tool = scope["SQLTool"]()
    approved = scope["QUALITY_SUMMARY_QUERY"]
    for query in ["SELECT * FROM system.billing.usage", approved + " UNION SELECT 1,2,3",
                  "WITH x AS (SELECT * FROM secrets) SELECT * FROM x", None, []]:
        assert tool.run(query)["status"] == "REFUSED"
    assert not calls
    assert tool.run(approved)["status"] == "OK"
    assert calls == [approved]

def test_quality_summary_requires_one_nonblank_run():
    spark = Mock()
    scope = load_tools(spark)
    tool = scope["SQLTool"]()
    row = dict(table_name="orders", result_status="PASS", rules=1, evaluation_run_id="run-A", invalid_ids=0, blocking_rules=0)
    for rows in ([dict(row, evaluation_run_id=" \t")], [dict(row, evaluation_run_id=True)],
                 [dict(row, table_name=" ")], [row, dict(row, result_status="FAIL", evaluation_run_id="run-B")]):
        spark.sql.return_value.limit.return_value.collect.return_value = [
            SimpleNamespace(asDict=lambda r=r: r) for r in rows]
        assert tool.run(scope["QUALITY_SUMMARY_QUERY"])["status"] == "UNAVAILABLE"


def test_missing_metric_is_not_a_zero():
    spark = Mock()
    scope = load_tools(spark)
    tool = scope["MetricTool"]()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    row = dict(val=0, total_rules=1, total_passed=0, total_failed=1, total_errors=0, evaluated_at=now, evidence_fresh=True,
               evaluation_run_id="run-A", quality_gate_status="FAILED")
    result = spark.sql.return_value.limit.return_value
    for readings in ([], [row, row], [dict(row, val=None)], [dict(row, val=float("nan"))],
                     [dict(row, val=float("inf"))], [dict(row, val=-1)], [dict(row, val=101)], [dict(row, val=6.3001)],
                     [dict(row, evidence_fresh=False)], [dict(row, evidence_fresh=None)]):
        result.collect.return_value = readings
        assert tool.get("quality_score")["status"] == "UNAVAILABLE"
    for key, invalid in (("total_rules", [True, 0, -1, 1.0, "1"]),
                         ("total_passed", [True, None, -1, 1, "0", 0.0]),
                         ("total_failed", [True, None, -1, 0, "1", 1.0]),
                         ("total_errors", [False, None, -1, 1, "0", 0.0]),
                         ("quality_gate_status", ["PENDING", None]),
                         ("evaluation_run_id", [" ", "\t", True, None])):
        for value in invalid:
            result.collect.return_value = [{**row, key: value}]
            assert tool.get("quality_score")["status"] == "UNAVAILABLE", (key, value)
    for bad in (dict(row, quality_gate_status="PASSED", total_errors=1, total_failed=0),
                dict(row, total_passed=1, total_failed=0), dict(row, val=1.0)):
        result.collect.return_value = [bad]
        assert tool.get("quality_score")["status"] == "UNAVAILABLE"
    result.collect.return_value = [row]
    assert tool.get("quality_score") == {"status": "OK", "metric": "quality_score", "value": 0.0,
                                         "total_rules": 1, "gate": "FAILED", "run_id": "run-A",
                                         "rule_counts": {"PASS": 0, "FAIL": 1, "ERROR": 0}}


def test_blocking_quality_attempt_persists_summary_before_publication():
    source = (ROOT / "03_data_quality_checks.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    guarded = next(node for node in tree.body if isinstance(node, ast.Try)
                   and "publish_quality_candidate" in ast.unparse(node))
    body = ast.unparse(ast.Module(body=guarded.body, type_ignores=[]))
    assert body.index("data_quality_kpi AS") < body.index("if empty_datasets:")
    assert body.index("if critical_failures:") < body.index("publish_quality_candidate")
    assert body.index("if error_failures:") < body.index("publish_quality_candidate")
    assert body.index("if errored:") < body.index("publish_quality_candidate")
    assert "pipeline_runs" in ast.unparse(ast.Module(body=guarded.finalbody, type_ignores=[]))


def test_publication_failure_leaves_no_passing_gate_or_raw_error():
    from datetime import datetime, timezone
    from unittest.mock import Mock

    import pytest

    tree = ast.parse((ROOT / "03_data_quality_checks.py").read_text(encoding="utf-8"))
    start = next(index for index, node in enumerate(tree.body)
                 if isinstance(node, ast.Assign) and any(
                     isinstance(target, ast.Name) and target.id == "gate_status"
                     for target in node.targets))
    finalization = compile(ast.Module(body=tree.body[start:], type_ignores=[]), "<quality-finalization>", "exec")
    for publication_error in (None, RuntimeError("private warehouse detail")):
        spark = Mock()
        publish = Mock(side_effect=publication_error)
        scope = dict(spark=spark, publish_quality_candidate=publish, CAT="workspace",
                     empty_datasets=[], critical_failures=[], error_failures=[], errored=0,
                     pending=object(), publication="publication", manifest="manifest",
                     datetime=datetime, timezone=timezone, NOW=datetime.now(timezone.utc),
                     RUN_ID="test-run", results=[object()], rules=[object()], passed=1, failed=0, PROJECT_VERSION="test")
        if publication_error:
            with pytest.raises(RuntimeError) as exc_info:
                exec(finalization, scope)
            assert exc_info.value is publication_error
        else:
            exec(finalization, scope)
        publish.assert_called_once()
        sql = [call.args[0] for call in spark.sql.call_args_list]
        assert any("'PENDING' AS quality_gate_status" in query for query in sql)
        state = "FAILED" if publication_error else "PASSED"
        assert sum("SET quality_gate_status" in query for query in sql) == 1
        assert f"SET quality_gate_status = '{state}'" in sql[-1]
        row = spark.createDataFrame.call_args.args[0][0]
        assert row[3] == ("FAILED" if publication_error else "SUCCEEDED")
        assert "private warehouse detail" not in row[-1]


def test_rule_execution_error_does_not_claim_records_passed():
    from unittest.mock import Mock

    source = (ROOT / "03_data_quality_checks.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    loop = next(node for node in tree.body if isinstance(node, ast.For)
                and isinstance(node.target, ast.Name) and node.target.id == "r")
    spark = Mock()
    spark.sql.side_effect = RuntimeError("private backend detail")
    rule = SimpleNamespace(rule_id="Q1", dataset="orders", field="amount", severity="critical",
                           rule_type="validity", description="Check amount", threshold=0)
    rule.check_expression = "SELECT COUNT(*) FROM workspace.retail_bronze.orders"
    from runpy import run_path
    policy = run_path(str(ROOT / "retail_quality_policy.py"))
    scope = dict(spark=spark, rules=[rule], reviewed={}, diagnostics={}, authorized_query=lambda *_: "check",
                 quality_rule_revision=policy.get("quality_rule_revision", lambda _: "missing"),
                 dataset_counts={"orders": 250}, results=[], errors=[], critical_failures=[], error_failures=[],
                 Row=lambda **columns: columns, RUN_ID="fixture", NOW=None)
    exec(compile(ast.Module(body=[loop], type_ignores=[]), "<quality-results>", "exec"), scope)
    row = scope["results"][0]
    assert row["total_records"] == 250 and row["status"] == "ERROR"
    assert len(row["rule_revision"]) == 64
    assert row["rule_revision"] == policy["quality_rule_revision"](rule)
    for key, value in [
        ("threshold", 1.0), ("severity", "warning"), ("field", "customer_id"),
        ("check_expression", "SELECT 0"),
    ]:
        changed = SimpleNamespace(**vars(rule))
        setattr(changed, key, value)
        assert policy["quality_rule_revision"](changed) != row["rule_revision"]
    assert rule.check_expression not in str(row)
    assert all(row[column] is None for column in ("passed_records", "failed_records", "failure_pct"))
    assert "could not be evaluated" in scope["critical_failures"][0]
    assert "private backend detail" not in str(scope["errors"])
    assert "createDataFrame(results, schema=RESULT_SCHEMA)" in source
