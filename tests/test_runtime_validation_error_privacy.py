"""Exercise the notebook's validation handlers without live data."""

import ast
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "RetailAI_EndToEnd_Lakehouse/07_runtime_validation.py"


def _checks(monkeypatch, workflow_id="123", gold=None, silver=None, optional_paths="true", quality_result=("run-1", "PASSED")):
    # Exercise real sibling imports even when this file runs independently;
    # another test's sys.path mutation must not provide the notebook directory.
    monkeypatch.syspath_prepend(str(NOTEBOOK.parent))
    def fail(*args, **kwargs):
        raise RuntimeError("synthetic provider response: private-example.invalid and raw record")

    def query(statement, *args, **kwargs):
        for table, count in (("retail_gold.live_sales_minute", gold),
                             ("retail_silver.fact_orders_realtime", silver)):
            if table in statement and count is not None:
                return SimpleNamespace(first=lambda: (count,))
        return fail()

    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    first = next(i for i, node in enumerate(tree.body)
                 if isinstance(node, ast.FunctionDef) and node.name == "add")
    last = next(i for i, node in enumerate(tree.body)
                if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "res")
    fixture = SimpleNamespace(
        conf=None,
        sql=query,
        table=fail,
        catalog=SimpleNamespace(tableExists=lambda _: True),
    )
    widgets = SimpleNamespace(
        dropdown=lambda *args: None, text=lambda *args: None,
        get=lambda name: {
            "stream_workflow_run_id": workflow_id,
            "validate_optional_paths": optional_paths, "deployed_source_revision": "a" * 64, "evaluation_run_id": "b" * 32,
        }.get(name, "123"),
    )
    checks = []
    contract = runpy.run_path(str(NOTEBOOK.with_name("retail_agent_contract.py")))
    fs = SimpleNamespace(head=lambda *_: "b" * 32)
    scope = {**contract, "spark": fixture, "dbutils": SimpleNamespace(widgets=widgets, fs=fs),
             "COMMITTED_ROWS_SQL": runpy.run_path(str(NOTEBOOK.with_name("retail_stream_recovery.py")))["COMMITTED_ROWS_SQL"],
             "CAT": "workspace", "Row": dict,
             **runpy.run_path(str(NOTEBOOK.with_name("retail_stream_policy.py"))),
             **runpy.run_path(str(NOTEBOOK.with_name("retail_demand_forecast.py"))), "RUN_ID": "fixture", "NOW": None, "NOW_UTC": None, "checks": checks}
    def quality_identity(*_):
        if isinstance(quality_result, Exception):
            raise quality_result
        return quality_result

    scope["core_quality_identity"] = quality_identity
    scope["required_business_date_queries"] = runpy.run_path(
        str(NOTEBOOK.with_name("retail_quality_policy.py"))
    )["required_business_date_queries"]
    exec(compile(ast.Module(body=tree.body[first:last], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    assert "private-example" not in str(checks)
    return {row["check_name"]: row for row in checks}


@pytest.mark.parametrize("workflow_id,gold,silver,expected", [
    ("123", 1, 2, "PASS"),
    ("123", 0, 1, "FAIL"),
    ("123", None, 1, "FAIL"),
    ("", 0, 1, "SKIP"),
    ("", None, 1, "SKIP"),
])
def test_stream_gold_is_required_for_a_workflow(monkeypatch, workflow_id, gold, silver, expected):
    result = _checks(monkeypatch, workflow_id, gold, silver)["realtime_rows"]
    assert result["category"] == "streaming" and result["status"] == expected


@pytest.mark.parametrize("silver,expected", [(5, "PASS"), (0, "FAIL"), (None, "FAIL")])
def test_scheduled_stream_requires_silver_even_when_gold_is_present(monkeypatch, silver, expected):
    result = _checks(monkeypatch, "123", 2, silver)["realtime_silver_rows"]
    assert result["category"] == "streaming" and result["status"] == expected


def test_persisted_validation_rows_exclude_provider_error_payloads(monkeypatch):
    by_name = _checks(monkeypatch)
    for name in ("uncurated_ingestion_batches", "ml_customer_coverage", "agent_routing_eval",
                 "realtime_rows", "realtime_silver_rows", "uc_volume_retail_ai_files",
                 "available_now_streaming", "current_available_now_invocation",
                 "lakeflow:orders_bronze_stream"):
        assert by_name[name]["status"] == "FAIL"
        assert by_name[name]["detail"] == "RuntimeError"


def test_stream_volume_setup_failure_keeps_raw_provider_error_out_of_job_trace():
    notebook = NOTEBOOK.with_name("06_realtime_streaming.py")
    tree = ast.parse(notebook.read_text(encoding="utf-8"))
    setup = next(node for node in tree.body if isinstance(node, ast.Try) and
                 "CREATE VOLUME IF NOT EXISTS" in ast.unparse(node))
    def fail(*args):
        raise PermissionError("fixture credentials from a provider response")

    scope = {"spark": SimpleNamespace(sql=fail), "CAT": "workspace",
             "FILE_VOLUME": "retail_ai_files"}
    with pytest.raises(RuntimeError, match="PermissionError") as captured:
        exec(compile(ast.Module(body=[setup], type_ignores=[]), str(notebook), "exec"), scope)
    assert "fixture credentials" not in str(captured.value)
    assert captured.value.__suppress_context__ is True


@pytest.mark.parametrize("value", ["", "TRUE", "tru", "false ", "yes"])
def test_optional_acceptance_cannot_silently_skip_invalid_mode(monkeypatch, value):
    with pytest.raises(ValueError, match="validate_optional_paths"):
        _checks(monkeypatch, optional_paths=value)


@pytest.mark.parametrize("quality,status", [(('run-1', 'PASSED'), 'PASS'), (('run-1', 'FAILED'), 'FAIL'),
                                             (RuntimeError('private-example.invalid'), 'FAIL')])
def test_core_runtime_requires_current_reconciled_passed_quality_gate(monkeypatch, quality, status):
    checks = _checks(monkeypatch, optional_paths="false", quality_result=quality)
    result = checks["quality_gate_curation_readback"]
    assert result["status"] == status
    assert "private-example.invalid" not in str(result)
