"""Reject invalid numeric evidence before candidate writes or model readback.

Generated JSON and fake storage/registry exercise source contracts only. These
checks do not execute native Delta operations or establish model acceptance.
"""

import ast
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "RetailAI_EndToEnd_Lakehouse"))
import retail_candidate_materialization as candidate
import retail_candidate_release as release
import retail_candidate_refresh as refresh
import retail_stream_policy as stream_policy
import test_candidate_materialization as storage
from test_weekly_selection_recovery import choose
from test_loaded_model_identity import load_fixture

TOKENS = ["NaN", "Infinity", "-Infinity", "1e999", "-1e999"]


def legacy_digest(value):
    """Model an invalid receipt written by the previous permissive encoder."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def notebook_function(name, **scope):
    source = ROOT / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
    node = next(n for n in ast.parse(source.read_text()).body if getattr(n, "name", "") == name)
    scope["json"] = json
    exec(compile(ast.Module([node], type_ignores=[]), str(source), "exec"), scope)
    return scope[name]


@pytest.mark.parametrize("token", TOKENS)
def test_nonfinite_candidate_receipt_rejected_before_queries_or_writes(monkeypatch, token):
    storage.fake_storage_content_oracle.__wrapped__(monkeypatch)
    spark, frames, receipt = storage.inputs()
    receipt["comparisons"] = {"window": {"source_orders": json.loads(token), "metric_rows": 1}}
    receipt["receipt_sha256"] = legacy_digest({k: v for k, v in receipt.items() if k != "receipt_sha256"})
    with pytest.raises(ValueError):
        storage.apply(spark, frames, receipt)
    assert spark.queries == [] and spark.writes == []


@pytest.mark.parametrize("token", TOKENS)
def test_nonfinite_nested_evidence_rejected_by_all_lifecycle_canonical_encoders(token):
    value = {"comparisons": [{"source_orders": json.loads(token)}]}
    for encode in (candidate._json, release._json, refresh._digest):
        with pytest.raises(ValueError):
            encode(value)


@pytest.mark.parametrize("token", TOKENS)
def test_nonfinite_weekly_metric_cannot_select_current_or_fallback_release(token):
    invalid = SimpleNamespace(copies=1, payload='{"gate_metrics":{"pr_auc":' + token + '}}')
    prior = SimpleNamespace(copies=1, payload='{"id":"prior","pr_auc":0.8}')
    expected = {"id": "prior", "pr_auc": .8}
    assert choose(invalid, prior) == (expected, expected, "RuntimeError")
    with pytest.raises(RuntimeError, match="Malformed"):
        choose(invalid, invalid)


@pytest.mark.parametrize("token", TOKENS)
def test_direct_model_readback_rejects_nonfinite_before_registry_or_artifact_calls(token):
    load, payload, downloaded = load_fixture()
    load.__globals__["json"] = json
    registry = load.__globals__["registry"]
    registry.get_model_version = Mock(wraps=registry.get_model_version)
    payload["gate_metrics"] = {"pr_auc": json.loads(token)}
    with pytest.raises(ValueError):
        load(payload)
    registry.get_model_version.assert_not_called()
    assert downloaded == []


@pytest.mark.parametrize("token", TOKENS)
def test_registry_release_metadata_rejected_before_registration_or_frame_creation(token):
    registry, pd, mlflow = Mock(), Mock(), Mock()
    registry.get_run.return_value = SimpleNamespace(data=SimpleNamespace(tags={
        "release_metadata": '{"example":[],"gate_metrics":{"pr_auc":' + token + '}}'}))
    pd.DataFrame.side_effect = AssertionError("Invalid evidence reached feature-frame creation")
    publish = notebook_function("publish_release", registry=registry, pd=pd, mlflow=mlflow)
    with pytest.raises(ValueError):
        publish("existing-run")
    pd.DataFrame.assert_not_called()
    assert mlflow.mock_calls == []


@pytest.mark.parametrize("token", TOKENS)
def test_checkpoint_offset_and_file_metadata_reject_nonfinite_values(token):
    with pytest.raises(ValueError):
        stream_policy.committed_source_offset('v1\n{"batchWatermarkMs":' + token + '}\n{"logOffset":0}')
    receipt = '{"path":"/landing/a.json","batchId":0,"timestamp":' + token + '}'
    with pytest.raises(ValueError):
        stream_policy.processed_landing_files(0, ["0"], lambda _: "v1\n" + receipt)


def test_finite_canonical_bytes_and_digests_remain_identical():
    value = {"comparisons": [{"rows": 7, "ratio": .25, "small": 1e-300, "large": 1e300}],
             "exact_money": "9007199254740993.005", "optional": None, "passed": True}
    previous = json.dumps(value, sort_keys=True, separators=(",", ":"))
    assert candidate._json(value) == release._json(value) == previous
    expected = hashlib.sha256(previous.encode()).hexdigest()
    assert candidate._digest(value) == release._digest(value) == refresh._digest(value) == expected


def test_finite_weekly_evidence_and_checkpoint_metadata_remain_accepted():
    payload = {"id": "current", "pr_auc": .8, "baseline_sd_orders_90d": 0.0}
    row = SimpleNamespace(copies=1, payload=json.dumps(payload))
    assert choose(row, None) == (payload, payload, None)
    assert stream_policy.committed_source_offset('v1\n{"batchWatermarkMs":123.0}\n{"logOffset":0}') == 0
    receipt = '{"path":"/landing/a.json","batchId":0,"timestamp":123.0}'
    assert stream_policy.processed_landing_files(0, ["0"], lambda _: "v1\n" + receipt) == {"a.json"}
