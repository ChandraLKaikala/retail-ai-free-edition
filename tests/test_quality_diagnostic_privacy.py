"""Execute the scheduled notebook's diagnostic block without workspace access."""
import ast
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest


PROJECT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
SPEC = importlib.util.spec_from_file_location("retail_quality_policy", PROJECT / "retail_quality_policy.py")
POLICY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(POLICY)


@pytest.mark.parametrize("matches, expected", [(2, 2), (50, 10), (0, 0)])
def test_notebook_persists_only_bounded_diagnostic_metadata(matches, expected):
    tree = ast.parse((PROJECT / "03_data_quality_checks.py").read_text(encoding="utf-8"))
    loop = next(
        node for node in tree.body
        if isinstance(node, ast.For) and isinstance(node.target, ast.Name) and node.target.id == "r"
    )
    diagnostic = next(
        node for node in loop.body
        if isinstance(node, ast.If) and "diagnostics" in {n.id for n in ast.walk(node.test) if isinstance(n, ast.Name)}
    )

    class DiagnosticQuery:
        def limit(self, maximum):
            assert maximum == 10
            self.result = min(maximum, matches)
            return self

        def count(self):
            return self.result

        def collect(self):
            pytest.fail("The notebook must not fetch failing row values")

    calls = []
    rows = []

    def sql(statement):
        calls.append(statement)
        return DiagnosticQuery()

    scope = {
        "status": "FAIL", "failed": 50,
        "r": SimpleNamespace(rule_id="QR025", dataset="orders", field="order_total"),
        "diagnostics": {"QR025": "approved diagnostic"},
        "spark": SimpleNamespace(sql=sql),
        "Row": dict, "RUN_ID": "run", "NOW": "now", "failure_samples": rows,
        "redacted_diagnostic_summary": POLICY.redacted_diagnostic_summary,
    }
    exec(compile(ast.Module(body=[diagnostic], type_ignores=[]), "<quality diagnostic>", "exec"), scope)
    assert calls == ["approved diagnostic"]
    assert rows == ([{
        "sample_id": "QR025_run_0", "rule_id": "QR025", "dataset": "orders", "field": "order_total",
        "failing_value": f"Diagnostic matches counted (cap 10): {expected}", "run_id": "run", "captured_at": "now",
    }] if expected else [])


def test_oversized_enabled_rule_manifest_stops_before_any_business_query():
    tree = ast.parse((PROJECT / "03_data_quality_checks.py").read_text(encoding="utf-8"))
    relevant = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id in {"reviewed", "rules", "diagnostics"}:
                relevant.append(node)
        if (isinstance(node, ast.If) and
                "rules" in {n.id for n in ast.walk(node.test) if isinstance(n, ast.Name)}):
            relevant.append(node)
            break

    approved = POLICY.reviewed_rules("workspace")
    enabled = [SimpleNamespace(rule_id=f"unique-{i}") for i in range(len(approved) + 1)]

    class Query:
        def limit(self, size):
            assert size == len(approved) + 1
            return self

        def collect(self):
            return enabled

    calls = []

    def sql(statement):
        calls.append(statement)
        return Query()

    scope = {
        "spark": SimpleNamespace(sql=sql), "CAT": "workspace",
        "reviewed_rules": POLICY.reviewed_rules, "diagnostic_queries": POLICY.diagnostic_queries,
    }
    with pytest.raises(RuntimeError, match="approved rule count"):
        exec(compile(ast.Module(body=relevant, type_ignores=[]), "<quality manifest>", "exec"), scope)
    assert len(calls) == 1 and ".quality_rules" in calls[0]
