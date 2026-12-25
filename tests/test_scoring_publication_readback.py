"""Run real scoring selection and post-write checks against isolated evidence."""
import ast
from datetime import date, datetime, timezone
from pathlib import Path
import re
from runpy import run_path
from types import SimpleNamespace as Row
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse"
BODY = ast.parse((ROOT / "04_ml_training.py").read_text()).body
CONTRACT = run_path(str(ROOT / "retail_score_contract.py"))
METADATA = {"f1": .8, "pr_auc": .7, "baseline_orders_90d": 10, "baseline_sd_orders_90d": 0,
            "labels": {"0": "High frequency", "1": "Low frequency", "2": "Medium frequency"}}


def select(changes=None, run_changes=None, *, fallback=True):
    current = {**METADATA, "churn_model": {"run_id": "current"}, **(changes or {})}
    prior = {**METADATA, "churn_model": {"run_id": "prior"}}
    registry = Mock()

    def lookup(run):
        info = {"run_id": run, "status": "FINISHED", "start_time": 1735689600000}
        if run == "current":
            info.update(run_changes or {})
        return Row(info=Row(**info))

    registry.get_run.side_effect = lookup
    scope = {**CONTRACT, "registry": registry, "datetime": datetime, "timezone": timezone,
             "get_or_train": lambda: current, "previous_release": lambda: prior if fallback else None,
             "load_release": lambda payload: ("churn", "segment", "anomaly"), "re": re}
    nodes = [n for n in BODY if getattr(n, "name", "") in {
        "load_scoring_release", "select_release", "rejection_code", "classify_release_fallback", "AmbiguousTrainingCandidate"
    } or (isinstance(n, ast.Assign) and isinstance(n.value, ast.Call) and getattr(n.value.func, "id", "") == "select_release")]
    exec(compile(ast.Module(nodes, type_ignores=[]), "<release>", "exec"), scope)
    return scope


@pytest.mark.parametrize("change", [
    {"f1": None}, {"pr_auc": True}, {"pr_auc": 1.1}, {"baseline_orders_90d": "0"},
    {"baseline_sd_orders_90d": -1}, {"baseline_orders_90d": float("inf")},
    {"labels": {"0": "Low frequency"}}, {"labels": {**METADATA["labels"], "1": "High frequency"}},
    {"labels": {**METADATA["labels"], "1": "unknown"}}, {"labels": {**METADATA["labels"], "01": "Low frequency"}},
])
def test_invalid_monitoring_or_segment_evidence_uses_verified_fallback(change):
    assert select(change)["release"]["churn_model"]["run_id"] == "prior"
    with pytest.raises(ValueError):
        select(change, fallback=False)


@pytest.mark.parametrize("change", [
    {"run_id": "other"}, {"status": "FAILED"}, {"start_time": False},
    {"start_time": -1}, {"start_time": 2**63 - 1},
])
def test_scoring_profile_cannot_use_another_or_unusable_training_run(change):
    assert select(run_changes=change)["release"]["churn_model"]["run_id"] == "prior"
    with pytest.raises(ValueError):
        select(run_changes=change, fallback=False)


def test_valid_release_carries_exact_training_date_through_scoring():
    scope = select()
    assert scope["release"]["churn_model"]["run_id"] == "current"
    assert scope["release_date"] == date(2025, 1, 1)
    scope["registry"].get_run.assert_called_once_with("current")


@pytest.mark.parametrize("fault", ["replacement", "unchanged_version", "changed_during_count", "publication", None])
def test_same_count_and_run_are_insufficient_after_score_publication(fault):
    start = next(i for i, n in enumerate(BODY) if isinstance(n, ast.Assign)
                 and getattr(n.targets[0], "id", "") == "active_pin")
    end = next(i for i, n in enumerate(BODY[start:], start) if isinstance(n, ast.For))
    predecessor = {"table": "demo.scores", "table_id": "old", "version": 7}
    observed = {**predecessor, "version": 7 if fault == "unchanged_version" else 8,
                "table_id": "replaced" if fault == "replacement" else "old"}
    final = {**observed, "version": 9} if fault == "changed_during_count" else observed
    spark = Mock()
    spark.sql.return_value.first.return_value = Row(n=10, foreign_rows=0)
    scope = dict(spark=spark, expected_rows=10, active_predecessor=predecessor, active_table="demo.scores",
                 table_pin=Mock(side_effect=[observed, final]), RUN_ID="scoring", publication_id="marker",
                 curation_version="v1", published_input=lambda: ("v1", "rotated" if fault == "publication" else "marker"))
    block = compile(ast.Module(BODY[start:end], type_ignores=[]), "<readback>", "exec")
    if fault:
        with pytest.raises(RuntimeError):
            exec(block, scope)
    else:
        exec(block, scope)
        assert scope["active_pin"] == observed
