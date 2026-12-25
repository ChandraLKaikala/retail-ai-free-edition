import ast
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize("reason,code", [
    ("Candidate failed the held-out prevalence/positive detection gate", "prevalence"),
    ("Candidate failed held-out two-class detection", "two_class"),
    ("Candidate regressed more than 0.02 against the previous release", "regression"),
    ("Invalid incumbent held-out evidence", None),
    ("Nonfinite held-out metrics", None),
])
def test_production_rejection_preserves_evidence_before_opening_final_or_logging_models(reason,code):
    path = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
    fn = next(n for n in ast.parse(path.read_text(encoding="utf-8")).body if getattr(n, "name", "") == "train_release")
    gate = next(n for n in fn.body if isinstance(n, ast.Try))
    final_sample = next(n for n in fn.body if isinstance(n,ast.Assign)
                        and isinstance(n.targets[0],ast.Name) and n.targets[0].id=="test")
    assert gate.end_lineno < final_sample.lineno
    recorded = {}
    @contextmanager
    def start_run(run_name):
        recorded["run_name"] = run_name
        yield SimpleNamespace(info=SimpleNamespace(run_id="candidate"))
    def fail(*args):
        raise ValueError(reason)
    scope = dict(churn_algorithm_name="LogisticRegression",validation_metrics={"f1":.93},validate_candidate=fail,gate_metrics={"f1":.5},incumbent_scores={"f1":.8},
                 gate=[0,1], prevalence=.5,report_only=False,as_of=date(2026,12,10),splits={"gate":60},
                 timedelta=timedelta,previous={"churn_model":{"version":"15"}},CONFIG_DIGEST="digest",
                 source_versions={"fact_orders":2},curation_version="v2",publication_id="pub",
                 mlflow=SimpleNamespace(start_run=start_run,
                    log_dict=lambda data,path: recorded.update(report=data,path=path),
                    set_tag=lambda key,value: recorded.update({key:value})))
    helper = next(n for n in ast.parse(path.read_text()).body if getattr(n,"name","")=="rejection_code")
    exec(compile(ast.Module([helper],type_ignores=[]),"<gate code>","exec"),scope)
    scope["rejection_scope"] = lambda previous: "week-scope"
    with pytest.raises(ValueError, match=reason):
        exec(compile(ast.Module([gate],type_ignores=[]),"<production gate>","exec"),scope)
    assert recorded["report"]["churn_algorithm_name"] == "LogisticRegression"
    assert recorded["report"]["validation_metrics"] == {"f1":.93}
    assert recorded["promotion_gate"]=="rejected"
    assert recorded.get("rejection_code")==code
    assert recorded.get("weekly_rejection")==("week-scope" if code else None)
    assert recorded["path"]=="evaluation/gate_rejection.json"
    assert recorded["report"]["gate_cutoff"]=="2026-10-11"
    assert recorded["report"]["incumbent_version"]=="15"
    assert recorded["report"]["gate_sample_size"]==2
    assert recorded["report"]["gate_metrics"]=={"f1":.5}
    assert all("final" not in key for key in recorded["report"])
