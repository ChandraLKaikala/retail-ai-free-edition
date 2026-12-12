"""Exercise the notebook's validation handlers without live data."""

import ast
from pathlib import Path
from types import SimpleNamespace


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py"


def test_persisted_validation_rows_exclude_provider_error_payloads():
    def fail(*args, **kwargs):
        raise RuntimeError("synthetic provider response: private-example.invalid and raw record")

    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    first = next(i for i, node in enumerate(tree.body)
                 if isinstance(node, ast.FunctionDef) and node.name == "add")
    last = next(i for i, node in enumerate(tree.body)
                if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "res")
    fixture = SimpleNamespace(
        conf=None,
        sql=fail,
        catalog=SimpleNamespace(tableExists=lambda _: True),
    )
    widgets = SimpleNamespace(
        dropdown=lambda *args: None, text=lambda *args: None,
        get=lambda name: "true" if name == "validate_optional_paths" else "123",
    )
    checks = []
    scope = {"spark": fixture, "dbutils": SimpleNamespace(widgets=widgets),
             "CAT": "workspace", "Row": dict, "RUN_ID": "fixture", "NOW": None, "checks": checks}
    exec(compile(ast.Module(body=tree.body[first:last], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    by_name = {row["check_name"]: row for row in checks}
    for name in ("uncurated_ingestion_batches", "ml_customer_coverage", "agent_routing_eval",
                 "uc_volume_retail_ai_files", "available_now_streaming", "current_available_now_invocation",
                 "lakeflow:orders_bronze_stream"):
        assert by_name[name]["status"] == "FAIL"
        assert by_name[name]["detail"] == "RuntimeError"
    assert "private-example" not in str(checks)
