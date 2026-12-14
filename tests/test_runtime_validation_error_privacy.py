"""Exercise the notebook's validation handlers without live data."""

import ast
import runpy
from pathlib import Path
from types import SimpleNamespace


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py"


def test_persisted_validation_rows_exclude_provider_error_payloads(monkeypatch):
    # Exercise real sibling imports even when this file runs independently;
    # another test's sys.path mutation must not provide the notebook directory.
    monkeypatch.syspath_prepend(str(NOTEBOOK.parent))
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
        table=fail,
        catalog=SimpleNamespace(tableExists=lambda _: True),
    )
    widgets = SimpleNamespace(
        dropdown=lambda *args: None, text=lambda *args: None,
        get=lambda name: {
            "validate_optional_paths": "true", "deployed_source_revision": "a" * 64, "evaluation_run_id": "b" * 32,
        }.get(name, "123"),
    )
    checks = []
    contract = runpy.run_path(str(NOTEBOOK.with_name("retail_agent_contract.py")))
    scope = {**contract, "spark": fixture, "dbutils": SimpleNamespace(widgets=widgets),
             "CAT": "workspace", "Row": dict, "RUN_ID": "fixture", "NOW": None, "NOW_UTC": None, "checks": checks}
    scope["required_business_date_queries"] = runpy.run_path(
        str(NOTEBOOK.with_name("retail_quality_policy.py"))
    )["required_business_date_queries"]
    exec(compile(ast.Module(body=tree.body[first:last], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    by_name = {row["check_name"]: row for row in checks}
    for name in ("uncurated_ingestion_batches", "ml_customer_coverage", "agent_routing_eval",
                 "uc_volume_retail_ai_files", "available_now_streaming", "current_available_now_invocation",
                 "lakeflow:orders_bronze_stream"):
        assert by_name[name]["status"] == "FAIL"
        assert by_name[name]["detail"] == "RuntimeError"
    assert "private-example" not in str(checks)


def test_stream_volume_setup_failure_keeps_raw_provider_error_out_of_job_trace():
    notebook = NOTEBOOK.with_name("06_realtime_streaming.py")
    tree = ast.parse(notebook.read_text(encoding="utf-8"))
    setup = next(node for node in tree.body if isinstance(node, ast.Try) and
                 "CREATE VOLUME IF NOT EXISTS" in ast.unparse(node))
    def fail(*args):
        raise PermissionError("fixture credentials from a provider response")

    scope = {"spark": SimpleNamespace(sql=fail), "CAT": "workspace",
             "FILE_VOLUME": "retail_ai_files"}
    import pytest
    with pytest.raises(RuntimeError, match="PermissionError") as captured:
        exec(compile(ast.Module(body=[setup], type_ignores=[]), str(notebook), "exec"), scope)
    assert "fixture credentials" not in str(captured.value)
    assert captured.value.__suppress_context__ is True
