"""Offline execution of selected notebook contracts without a workspace."""
import ast
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"

def load_tools(spark):
    tree = ast.parse((ROOT / "05_genai_agent.py").read_text())
    nodes = [node for node in tree.body if
             isinstance(node, ast.ClassDef) and node.name in ("SQLTool", "MetricTool", "QualityAgent")
             or isinstance(node, ast.Assign) and any(
                 isinstance(target, ast.Name) and target.id == "QUALITY_SUMMARY_QUERY" for target in node.targets)]
    scope = {"CAT": "workspace", "spark": spark}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<agent-tools>", "exec"), scope)
    return scope

def test_sql_tool_executes_only_exact_reviewed_query():
    calls = []
    class Query:
        def limit(self, value):
            assert value == 100
            return self
        def collect(self):
            return []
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

def test_missing_metric_is_not_a_zero():
    spark = SimpleNamespace(sql=lambda _: SimpleNamespace(first=lambda: {"val": None}))
    scope = load_tools(spark)
    tool = scope["MetricTool"]()
    assert tool.get("quality_score")["status"] == "ERROR"
    spark.sql = lambda _: SimpleNamespace(first=lambda: None)
    assert tool.get("quality_score")["status"] == "ERROR"
    spark.sql = lambda _: SimpleNamespace(first=lambda: {"val": 0})
    assert tool.get("quality_score") == {"status": "OK", "metric": "quality_score", "value": 0.0}

def test_blocking_quality_attempt_persists_summary_before_publication():
    source = (ROOT / "03_data_quality_checks.py").read_text()
    tree = ast.parse(source)
    guarded = next(node for node in tree.body if isinstance(node, ast.Try)
                   and "publish_quality_candidate" in ast.unparse(node))
    body = ast.unparse(ast.Module(body=guarded.body, type_ignores=[]))
    assert body.index("data_quality_kpi AS") < body.index("if empty_datasets:")
    assert body.index("if critical_failures:") < body.index("publish_quality_candidate")
    assert body.index("if error_failures:") < body.index("publish_quality_candidate")
    assert body.index("if errored:") < body.index("publish_quality_candidate")
    assert "pipeline_runs" in ast.unparse(ast.Module(body=guarded.finalbody, type_ignores=[]))
