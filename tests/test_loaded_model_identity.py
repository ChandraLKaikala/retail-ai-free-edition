import ast
import json
from pathlib import Path
import re
from types import SimpleNamespace

import pytest


SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"


def load_fixture(corrupt=None, mixed=False):
    definition = next(n for n in ast.parse(SOURCE.read_text(encoding="utf-8")).body if getattr(n, "name", None) == "load_release")
    downloaded = []
    def read(name, version):
        identity = dict(name=name, version=version, status="READY",
                        run_id="other" if mixed and name.endswith("segmentation_model") else "run")
        if corrupt:
            identity.update(corrupt)
        return SimpleNamespace(**identity)
    scope = {"ML":"fixture", "registry":SimpleNamespace(get_model_version=read), "re":re, "json":json,
             "mlflow":SimpleNamespace(sklearn=SimpleNamespace(load_model=downloaded.append))}
    exec(compile(ast.Module([definition], type_ignores=[]), "<release>", "exec"), scope)
    payload = {name: {"version":"1", "uri":f"models:/fixture.{name}/1",
                       "run_id":"other" if mixed and name=="segmentation_model" else "run"}
               for name in ("churn_model","segmentation_model")}
    payload["anomaly_uri"] = "runs:/run/anomaly_pipeline"
    return scope["load_release"], payload, downloaded


@pytest.mark.parametrize("corrupt", [{"name":"wrong_model"}, {"version":"2"}, {"run_id":"wrong"}, {"status":"PENDING_REGISTRATION"}])
def test_mismatched_registry_response_rejected_before_loading(corrupt):
    load, payload, downloaded = load_fixture(corrupt)
    with pytest.raises(ValueError,match="identity"):
        load(payload)
    assert not downloaded


def test_load_requires_models_from_one_release_and_accepts_legacy_references():
    load,payload,downloaded = load_fixture(mixed=True)
    with pytest.raises(ValueError,match="different training runs"):
        load(payload)
    assert not downloaded
    load,payload,downloaded = load_fixture()
    load(payload)
    assert downloaded == [payload[k]["uri"] for k in ("churn_model","segmentation_model")] + [payload["anomaly_uri"]]


@pytest.mark.parametrize("registration, refreshed", [
    ({"name": "other.model", "version": "4", "status": "READY"}, None),
    ({"name": "demo.retail_ml.churn_model", "version": "bad", "status": "READY"}, None),
    ({"name": "demo.retail_ml.churn_model", "version": "4", "status": "PENDING_REGISTRATION"},
     {"name": "demo.retail_ml.churn_model", "version": "5", "status": "READY"}),
    ({"name": "demo.retail_ml.churn_model", "version": "4", "status": "PENDING_REGISTRATION"},
     {"name": "other.model", "version": "4", "status": "READY"}),
])
def test_registration_requires_the_exact_model_and_version_before_artifact_load(registration, refreshed):
    from unittest.mock import Mock

    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    function = next(node for node in tree.body if getattr(node, "name", "") == "verified_version")
    registry = Mock()
    registry.search_model_versions.return_value = []
    if refreshed is not None:
        registry.get_model_version.return_value = SimpleNamespace(run_id="abc", **refreshed)
    mlflow = Mock()
    mlflow.register_model.return_value = SimpleNamespace(run_id="abc", **registration)
    mlflow.sklearn.load_model.side_effect = AssertionError("Unexpected artifact load")
    scope = dict(registry=registry, mlflow=mlflow, ML="demo.retail_ml",
                 time=SimpleNamespace(sleep=lambda _: None), MlflowException=RuntimeError, re=re)
    exec(compile(ast.Module(body=[function], type_ignores=[]), "<registration>", "exec"), scope)
    with pytest.raises(RuntimeError, match="identity"):
        scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    mlflow.sklearn.load_model.assert_not_called()


@pytest.mark.parametrize("invalid", ["01", True, "9" * 40])
def test_registry_search_cannot_alias_or_exhaust_version_identity(invalid):
    from unittest.mock import Mock

    fn = next(node for node in ast.parse(SOURCE.read_text()).body if getattr(node, "name", "") == "verified_version")
    registry, mlflow = Mock(), Mock()
    registry.search_model_versions.return_value = [
        SimpleNamespace(name="demo.retail_ml.churn_model", version=invalid, run_id="abc", status="READY")
    ]
    scope = dict(registry=registry, mlflow=mlflow, ML="demo.retail_ml", re=re,
                 time=SimpleNamespace(sleep=lambda _: None), MlflowException=RuntimeError)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<registration>", "exec"), scope)
    with pytest.raises(RuntimeError, match="invalid or duplicate"):
        scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    mlflow.register_model.assert_not_called()
    mlflow.sklearn.load_model.assert_not_called()


def test_registration_polling_refuses_a_version_from_another_training_run():
    from unittest.mock import Mock

    fn = next(node for node in ast.parse(SOURCE.read_text()).body if getattr(node, "name", "") == "verified_version")
    registry, mlflow = Mock(), Mock()
    name = "demo.retail_ml.churn_model"
    registry.search_model_versions.return_value = [SimpleNamespace(
        name=name, version="1", status="PENDING_REGISTRATION", run_id="abc",
    )]
    registry.get_model_version.side_effect = [
        SimpleNamespace(name=name, version="1", status="PENDING_REGISTRATION", run_id="other"),
        AssertionError("Do not poll after a foreign writer appears"),
    ]
    scope = dict(registry=registry, mlflow=mlflow, ML="demo.retail_ml", re=re,
                 time=SimpleNamespace(sleep=lambda _: None), MlflowException=RuntimeError)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<registration>", "exec"), scope)
    with pytest.raises(RuntimeError, match="identity"):
        scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    mlflow.sklearn.load_model.assert_not_called()


def test_release_receipt_rejects_artifact_reference_with_path_separators():
    load, payload, downloaded = load_fixture()
    for name in ("churn_model", "segmentation_model"):
        payload[name]["run_id"] = "run/.."
    payload["anomaly_uri"] = "runs:/run/../anomaly_pipeline"
    with pytest.raises(ValueError, match="identity"):
        load(payload)
    assert not downloaded


def test_registry_recovery_cannot_allocate_after_wrong_artifact_or_unbounded_page():
    from unittest.mock import Mock

    fn = next(node for node in ast.parse(SOURCE.read_text()).body if getattr(node, "name", "") == "verified_version")
    registry, mlflow = Mock(), Mock()

    class Page(list):
        token = "a" * 4097

    registry.search_model_versions.return_value = Page()
    scope = dict(registry=registry, mlflow=mlflow, ML="demo.retail_ml", re=re,
                 time=SimpleNamespace(sleep=lambda _: None), MlflowException=RuntimeError)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<registration>", "exec"), scope)
    verify = scope["verified_version"]
    with pytest.raises(ValueError, match="artifact identity"):
        verify("segmentation_model", "runs:/abc/churn_pipeline", [1])
    registry.search_model_versions.assert_not_called()
    with pytest.raises(RuntimeError, match="pagination"):
        verify("churn_model", "runs:/abc/churn_pipeline", [1])
    registry.search_model_versions.assert_called_once()
    mlflow.register_model.assert_not_called()


def test_daily_loader_rejects_out_of_range_weekly_model_version():
    load, payload, downloaded = load_fixture()
    payload["churn_model"]["version"] = str(2**63)
    payload["churn_model"]["uri"] = f"models:/fixture.churn_model/{2**63}"
    with pytest.raises(ValueError, match="version mismatch"):
        load(payload)
    assert not downloaded
