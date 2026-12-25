"""Exercise incumbent, weekly release and staging boundaries without registry or Delta writes."""
import ast
import json
from pathlib import Path
import re
from types import SimpleNamespace as Row
from unittest.mock import Mock

import pytest

SOURCE = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
TREE = ast.parse(SOURCE.read_text())
DEFS = {node.name: node for node in TREE.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))}


def execute(nodes, scope):
    exec(compile(ast.Module(nodes, type_ignores=[]), str(SOURCE), "exec"), scope)


@pytest.mark.parametrize("fault", ["uri", "run", None])
def test_gate_uses_only_the_verified_incumbent(fault):
    payload = {name: dict(version="1", run_id="training", uri=f"models:/demo.{name}/1")
               for name in ("churn_model", "segmentation_model")}
    payload["anomaly_uri"] = "runs:/training/anomaly_pipeline"
    if fault == "uri":
        payload["churn_model"]["uri"] = "models:/demo.churn_model/2"
    registry = Mock()
    registry.get_model_version.side_effect = lambda name, version: Row(
        name=name, version=version, run_id="other" if fault == "run" else "training", status="READY")
    scope = dict(ML="demo", mlflow=Mock(), registry=registry, re=re, json=json,
                 previous=payload, churn_metrics=Mock(), gate=object())
    branch = next(n for n in DEFS["train_release"].body
                  if isinstance(n, ast.If) and ast.unparse(n.test) == "previous is not None")
    if fault:
        with pytest.raises(ValueError, match="mismatch"):
            execute([DEFS["load_release"], branch], scope)
        scope["mlflow"].sklearn.load_model.assert_not_called()
        scope["churn_metrics"].assert_not_called()
    else:
        execute([DEFS["load_release"], branch], scope)
        scope["mlflow"].sklearn.load_model.assert_called_once_with("models:/demo.churn_model/1")
        scope["churn_metrics"].assert_called_once()


@pytest.mark.parametrize("fault", ["curation_changed", "competing_release", None])
def test_registration_rechecks_curation_and_its_own_weekly_receipt(fault):
    spark = Mock()
    candidate = {"churn_model": {"run_id": "approved"}}
    observed = {"churn_model": {"run_id": "other"}} if fault == "competing_release" else candidate
    spark.sql.return_value.first.return_value = observed
    current = ["approved"]

    def register(_):
        if fault == "curation_changed":
            current[0] = "replaced"
        return candidate

    scope = dict(current_row=None, bounds=Row(train_through="bounded"), registry=Mock(),
                 dbutils=Mock(), previous_release=lambda: None, finished_training_candidate=lambda _: "approved",
                 curation_version="v1", publication_id="approved", published_input=lambda: ("v1", current[0]),
                 publish_release=register, spark=spark, ML="demo", week="week", json=json,
                 verified_week_payload=lambda row: row)
    execute([DEFS["get_or_train"], DEFS["AmbiguousTrainingCandidate"]], scope)
    if fault:
        with pytest.raises(scope["AmbiguousTrainingCandidate"]):
            scope["get_or_train"]()
        if fault == "curation_changed":
            spark.sql.assert_not_called()
    else:
        assert scope["get_or_train"]() == candidate


class Frame:
    def __init__(self, row):
        self.row = row

    def select(self, *names):
        return Frame({k: self.row[k] for k in names})

    def subtract(self, other):
        return Row(take=lambda n: [] if self.row == other.row else [self.row])


@pytest.mark.parametrize("changed", ["orders_90d", "orders_30d", "active_days_90d", "recency_days", "tenure_days", None])
@pytest.mark.parametrize("tenure", [True, False])
def test_staged_features_match_the_pinned_customer_inputs(changed, tenure):
    observed = dict(customer_id="C0000001", orders_90d=5, orders_30d=2, active_days_90d=3, recency_days=2,
                    tenure_days=40)
    expected = Frame(observed.copy())
    if not tenure:
        observed["tenure_days"] = None
    if changed and observed[changed] is not None:
        observed[changed] += 1

    def sql(statement, args=None):
        if args is None:
            projection = statement.split(" FROM ", 1)[0].removeprefix("SELECT ")
            return Frame(observed).select(*projection.split(", "))
        return Row(first=lambda: Row(n=1, unique_ids=1, bad=0))

    scope = dict(spark=Row(sql=sql), stage_table="demo.stage", RUN_ID="score", as_of="cutoff",
                 release={"churn_model": {"run_id": "train", "version": "1"}, "segmentation_model": {"version": "1"},
                          "labels": {"0": "Low frequency", "1": "High frequency", "2": "Medium frequency"}},
                 source_versions={"fact_orders": 1, "dim_customers": 1}, publication_id="curation",
                 features=lambda _: expected, churn=Row(feature_names_in_=["tenure_days"] if tenure else []),
                 FEAT=["orders_90d", "active_days_90d", "recency_days", "orders_30d"])
    execute([DEFS["reconcile_stage"]], scope)
    if changed and (tenure or changed != "tenure_days"):
        with pytest.raises(ValueError, match="features"):
            scope["reconcile_stage"]({"version": 1})
    else:
        assert scope["reconcile_stage"]({"version": 1}) == 1
