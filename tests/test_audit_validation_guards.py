"""Generated-data regressions for setup, DQ and incomplete-ingestion guards."""

import ast
from pathlib import Path
import runpy
import sqlite3
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = ROOT / "RetailAI_EndToEnd_Lakehouse"


def test_setup_fails_when_required_volume_cannot_be_created(capsys):
    path = NOTEBOOKS / "00_setup.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    guard = next(node for node in tree.body if isinstance(node, ast.Try)
                 and "CREATE VOLUME IF NOT EXISTS" in ast.unparse(node))

    def denied(_statement):
        raise PermissionError("synthetic-private-error-detail")

    scope = {"spark": SimpleNamespace(sql=denied), "CAT": "retail_demo_test",
             "FILE_VOLUME": "retail_ai_files"}
    with pytest.raises(RuntimeError, match="PermissionError") as caught:
        exec(compile(ast.Module(body=[guard], type_ignores=[]), str(path), "exec"), scope)
    assert caught.value.__suppress_context__ is True
    assert "synthetic-private-error-detail" not in str(caught.value) + capsys.readouterr().out


@pytest.mark.parametrize("severity", [None, "", "Critical", "warn", "disabled", True])
def test_unrecognized_quality_severity_cannot_disable_the_gate(severity):
    policy = runpy.run_path(str(NOTEBOOKS / "retail_quality_policy.py"))
    reviewed = {rule[0]: rule for rule in policy["reviewed_rules"]("retail_demo_test")}
    source = reviewed["QR001"]
    rule = SimpleNamespace(rule_id=source[0], dataset=source[1], field=source[2],
                           check_expression=source[8], severity=severity)
    with pytest.raises(ValueError, match="severity"):
        policy["authorized_query"](rule, reviewed)


@pytest.mark.parametrize("severity", ["critical", "error", "warning", "informational"])
def test_reviewed_quality_severity_remains_operator_configurable(severity):
    policy = runpy.run_path(str(NOTEBOOKS / "retail_quality_policy.py"))
    reviewed = {rule[0]: rule for rule in policy["reviewed_rules"]("retail_demo_test")}
    source = reviewed["QR001"]
    rule = SimpleNamespace(rule_id=source[0], dataset=source[1], field=source[2],
                           check_expression=source[8], severity=severity)
    assert policy["authorized_query"](rule, reviewed) == source[8]


def test_runtime_validation_counts_every_unfinished_or_unknown_receipt():
    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text(encoding="utf-8"))
    queries = next(node.value for node in tree.body if isinstance(node, ast.Assign)
                   and getattr(node.targets[0], "id", None) == "queries")
    row = next(node for node in queries.elts if ast.literal_eval(node.elts[0]) == "uncurated_ingestion_batches")
    statement = eval(compile(ast.Expression(row.elts[1]), "<manifest-check>", "eval"), {"CAT": "fixture"})
    statement = statement.replace("fixture.retail_monitoring.ingestion_manifest", "manifest")
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE manifest(status TEXT)")
        db.executemany("INSERT INTO manifest VALUES (?)", [(value,) for value in (
            "CURATED", "STARTED", "BRONZE_WRITTEN", "TRANSFORMED", "UNKNOWN", None
        )])
        assert db.execute(statement).fetchone()[0] == 5


@pytest.mark.parametrize("expanded, expected_merges", [(True, 1), (False, 0)])
def test_supplier_aggregate_refreshes_when_expanded_products_are_ingested(expanded, expected_merges):
    path = NOTEBOOKS / "02_silver_gold_pipeline.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    definition = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "publish")
    assignments = [node for node in tree.body if isinstance(node, ast.Assign)
                   and getattr(node.targets[0], "id", None) in {
                       "expanded_dimensions_and_returns", "incremental_silver", "incremental_gold", "date_sensitive"
                   }]
    fields = ["supplier_id", "supplier_name", "country", "tier", "rating", "lead_time_days", "product_count"]
    calls = []

    def sql(statement):
        calls.append(statement)
        return SimpleNamespace(columns=fields)

    scope = {"spark": SimpleNamespace(sql=sql, table=lambda _: SimpleNamespace(columns=fields),
                                     catalog=SimpleNamespace(tableExists=lambda _: True)),
             "CAT": "fixture", "batch_sql": "'expanded_v1_20261210'", "full_snapshot": False,
             "has_expanded_batch": expanded, "has_daily_batch": True}
    exec(compile(ast.Module(body=assignments + [definition], type_ignores=[]), str(path), "exec"), scope)
    scope["publish"]("retail_gold.supplier_performance", "supplier_id", "SELECT generated_supplier_fixture")
    merges = [query for query in calls if "MERGE INTO" in query]
    assert len(merges) == expected_merges
    assert all("WHEN NOT MATCHED BY SOURCE THEN DELETE" not in query for query in merges)


def test_results_dashboard_uses_exact_thirty_calendar_days():
    path = NOTEBOOKS / "RESULTS_DASHBOARD.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    query = next(node for node in ast.walk(tree) if isinstance(node, ast.JoinedStr)
                 and any(isinstance(part, ast.Constant) and isinstance(part.value, str)
                         and "retail_gold.daily_sales_summary" in part.value for part in node.values))
    statement = eval(compile(ast.Expression(query), str(path), "eval"), {"CAT": "fixture"})
    statement = statement.replace("fixture.retail_gold.daily_sales_summary", "sales")
    statement = statement.replace("try_cast(order_date AS DATE)", "order_date")
    statement = statement.replace("current_date()", "'2026-12-14'")
    with sqlite3.connect(":memory:") as db:
        from datetime import date, timedelta
        db.create_function("date_sub", 2, lambda day, count: str(date.fromisoformat(day) - timedelta(days=count)))
        db.execute("CREATE TABLE sales(order_date, channel, total_orders, total_revenue, avg_order_value)")
        db.executemany("INSERT INTO sales VALUES (?, 'web', 1, 10, 10)",
                       [(value,) for value in ("2026-11-14", "2026-11-15", "2026-12-14", "2026-12-15")])
        assert [row[0] for row in db.execute(statement)] == ["2026-12-14", "2026-11-15"]


def test_app_product_revenue_is_labeled_net_of_refunds():
    tree = ast.parse((ROOT / "extensions/app/app.py").read_text(encoding="utf-8"))
    assignment = next(node for node in tree.body if isinstance(node, ast.Assign)
                      and getattr(node.targets[0], "id", None) == "QUERIES")
    query_node = next(value for key, value in zip(assignment.value.keys, assignment.value.values)
                      if ast.literal_eval(key) == "products")
    statement = eval(compile(ast.Expression(query_node), "<app-products>", "eval"), {"CATALOG": "fixture"})
    statement = statement.replace("fixture.retail_gold.product_kpis", "products")
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE products(product_name, total_revenue, approved_refunds, avg_review_rating)")
        db.execute("INSERT INTO products VALUES ('fixture', 8.75, 1.25, 4.0)")
        result = db.execute(statement)
        assert [column[0] for column in result.description] == ["product_name", "net_revenue", "refunds", "rating_avg"]
        assert result.fetchone() == ("fixture", 8.75, 1.25, 4.0)
