import ast
from runpy import run_path
from pathlib import Path
from types import SimpleNamespace

import pytest


def choose(current, previous):
    folder = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
    source = (folder / "04_ml_training.py").read_text(encoding="utf-8")
    names = {"previous_release","verified_week_payload","get_or_train","select_release","AmbiguousTrainingCandidate"}
    nodes = [n for n in ast.parse(source).body if getattr(n,"name","") in names]
    scope = dict(current_row=current, previous_row=previous,
                 decode_model_release=run_path(str(folder / "retail_score_contract.py"))["decode_model_release"])
    exec(compile(ast.Module(nodes,type_ignores=[]),"<real release selection>","exec"),scope)
    return scope["select_release"](scope["get_or_train"],scope["previous_release"],dict)


def test_good_current_release_survives_invalid_prior_receipt():
    current = SimpleNamespace(copies=1,payload='{"id":"current"}')
    prior = SimpleNamespace(copies=2,payload='{"id":"ambiguous"}')
    assert choose(current,prior)==({"id":"current"},{"id":"current"},None)


def test_invalid_current_receipt_uses_only_a_validated_prior_release():
    current = SimpleNamespace(copies=2,payload='{"id":"ambiguous"}')
    prior = SimpleNamespace(copies=1,payload='{"id":"prior"}')
    assert choose(current,prior)==({"id":"prior"},{"id":"prior"},"RuntimeError")
    with pytest.raises(RuntimeError,match="ambiguous"):
        choose(current,None)
    with pytest.raises(RuntimeError,match="Malformed"):
        choose(current,SimpleNamespace(copies=1,payload='{}'))


@pytest.mark.parametrize("payload", [
    '{"id":"original","id":"replaced"}',
    '{"model":{"run_id":"original","run_id":"replaced"}}',
])
def test_duplicate_keys_cannot_select_a_weekly_model_release(payload):
    current = SimpleNamespace(copies=1, payload=payload)
    prior = SimpleNamespace(copies=1, payload='{"id":"prior"}')
    assert choose(current, prior) == ({"id": "prior"}, {"id": "prior"}, "RuntimeError")
    with pytest.raises(RuntimeError, match="Malformed"):
        choose(current, None)


def test_ambiguous_training_recovery_does_not_select_a_fallback():
    source = (Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py").read_text()
    nodes = [n for n in ast.parse(source).body if getattr(n, "name", "") in
             {"select_release", "AmbiguousTrainingCandidate"}]
    scope = {}
    exec(compile(ast.Module(nodes, type_ignores=[]), "<real release selection>", "exec"), scope)
    def ambiguous():
        raise scope["AmbiguousTrainingCandidate"]("Multiple finished training candidates")
    def unexpected_fallback():
        pytest.fail("Ambiguous recovery must stop before loading a fallback.")
    with pytest.raises(scope["AmbiguousTrainingCandidate"]):
        scope["select_release"](ambiguous, unexpected_fallback, dict)
