"""Reject invalid numeric evidence before candidate writes or model readback.

Generated JSON and fake storage/registry exercise source contracts only. These
checks do not execute native Delta operations or establish model acceptance.
"""

import ast
import hashlib
import json
import re
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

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
from retail_score_contract import decode_model_release, validate_scoring_metadata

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
    registry.get_run.return_value = SimpleNamespace(
        info=SimpleNamespace(run_id="existing-run", status="FINISHED"),
        data=SimpleNamespace(tags={"release_key": "week-1", "promotion_gate": "passed",
            "release_metadata": '{"example":[],"gate_metrics":{"pr_auc":' + token + '}}'}),
    )
    pd.DataFrame.side_effect = AssertionError("Invalid evidence reached feature-frame creation")
    publish = notebook_function("publish_release", registry=registry, pd=pd, mlflow=mlflow,
                                re=re, decode_model_release=decode_model_release, release_key="week-1")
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


@pytest.mark.parametrize(("identity", "status", "tag_adjustment", "payload", "message"), [
    ("wrong-run", "FINISHED", {}, None, "approved source"),
    ("existing-run", "FAILED", {}, None, "approved source"),
    ("existing-run", "FINISHED", {"release_key": "other-week"}, None, "approved source"),
    ("existing-run", "FINISHED", {"promotion_gate": "rejected"}, None, "approved source"),
    ("existing-run", "FINISHED", {"weekly_rejection": "rejected"}, None, "approved source"),
    ("existing-run", "FINISHED", {"rejection_code": "two_class"}, None, "approved source"),
    ("existing-run", "FINISHED", {}, '{"example":[{"order_count":2}],"version":1,"version":2}', "Duplicate"),
    ("existing-run", "FINISHED", {}, '{"example":[{"order_count":1},{"order_count":2},{"order_count":3},{"order_count":4}]}', "examples"),
    ("existing-run", "FINISHED", {}, '{"example":[{"order_count":true}]}', "examples"),
    ("existing-run", "FINISHED", {}, '{"example":[{"unapproved_feature":2}]}', "examples"),
    ("existing-run", "FINISHED", {}, '{"example":[{"order_count":2}]}', "segment labels"),
    ("existing-run", "FINISHED", {}, '{"example":[{"order_count":2}],'
     '"labels":{"0":"High frequency","1":"Medium frequency","2":"Low frequency"}}', "monitoring metrics"),
    ("existing-run", "FINISHED", {}, '{"examples":[]}', "examples"),
])
def test_candidate_registration_uses_exact_training_run_and_bounded_examples(
    identity, status, tag_adjustment, payload, message,
):
    registry, pd, mlflow = Mock(), Mock(), Mock()
    tags = {"release_key": "week-1", "promotion_gate": "passed",
            "release_metadata": payload or '{"example":[{"order_count":2}]}'}
    tags.update(tag_adjustment)
    registry.get_run.return_value = SimpleNamespace(
        info=SimpleNamespace(run_id=identity, status=status),
        data=SimpleNamespace(tags=tags),
    )
    publish = notebook_function(
        "publish_release", registry=registry, pd=pd, mlflow=mlflow, re=re,
        validate_scoring_metadata=validate_scoring_metadata,
        decode_model_release=decode_model_release, release_key="week-1", CHURN_FEAT=["order_count"],
    )
    with pytest.raises(ValueError, match=message):
        publish("existing-run")
    pd.DataFrame.assert_not_called()
    assert mlflow.mock_calls == []


def test_approved_finished_training_can_reach_artifact_smoke_check():
    registry, pd, mlflow = Mock(), Mock(), Mock()
    payload = {"example": [{"order_count": 2}], "training_data_through": "2026-12-01",
               "pr_auc": 0.8, "f1": 0.5, "baseline_orders_90d": 3.0, "baseline_sd_orders_90d": 0,
               "labels": {"0": "High frequency", "1": "Low frequency", "2": "Medium frequency"}}
    registry.get_run.return_value = SimpleNamespace(
        info=SimpleNamespace(run_id="existing-run", status="FINISHED"),
        data=SimpleNamespace(tags={
            "release_key": "week-1", "promotion_gate": "passed",
            "release_metadata": json.dumps(payload),
        }),
    )


    pd.DataFrame.return_value = MagicMock()
    model = mlflow.sklearn.load_model.return_value
    model.feature_names_in_ = ["order_count"]
    model.predict.return_value = [1]
    verified = Mock(return_value={"uri": "models:/demo/1"})
    numpy = Mock()
    numpy.testing.assert_array_equal = Mock()
    numpy.isfinite.return_value.all.return_value = True
    publish = notebook_function(
        "publish_release", registry=registry, pd=pd, mlflow=mlflow, re=re, np=numpy,
        decode_model_release=decode_model_release, verified_version=verified,
        validate_scoring_metadata=validate_scoring_metadata,
        release_key="week-1", CHURN_FEAT=["order_count"], FEAT=["order_count"],
    )
    with pytest.raises(ValueError, match="Invalid approved training run identity"):
        publish("not/a/run")
    registry.get_run.assert_not_called()
    result = publish("existing-run")
    pd.DataFrame.assert_called_once_with(payload["example"])
    assert verified.call_count == 2
    assert result["training_data_through"] == payload["training_data_through"]
    assert result["anomaly_uri"] == "runs:/existing-run/anomaly_pipeline"
