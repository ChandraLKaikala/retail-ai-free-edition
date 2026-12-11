import ast
from pathlib import Path
import re
from types import SimpleNamespace

import pytest


def load_fixture(corrupt=None, mixed=False):
    path = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
    definition = next(n for n in ast.parse(path.read_text(encoding="utf-8")).body if getattr(n, "name", None) == "load_release")
    downloaded = []
    def read(name, version):
        identity = dict(name=name, version=version, status="READY",
                        run_id="other" if mixed and name.endswith("segmentation_model") else "run")
        if corrupt:
            identity.update(corrupt)
        return SimpleNamespace(**identity)
    scope = {"ML":"fixture", "registry":SimpleNamespace(get_model_version=read), "re":re,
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
