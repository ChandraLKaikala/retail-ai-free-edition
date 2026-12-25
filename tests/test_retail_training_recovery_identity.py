"""Behavior for ambiguous interrupted weekly release recovery."""
import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
ORDERED = "abc123"


@pytest.mark.parametrize("run_ids", [[], [ORDERED], [ORDERED, "other"], [ORDERED, ORDERED], [None], [" "]])
def test_restore_only_a_unique_finished_training_candidate(run_ids):
    tree = ast.parse(SOURCE.read_text())
    nodes = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))
             and node.name in {"get_or_train", "finished_training_candidate", "AmbiguousTrainingCandidate"}]
    operations = []
    receipt = {"run_id": ORDERED if run_ids else "new-id"}

    class Registry:
        def get_experiment_by_name(self, _):
            return SimpleNamespace(experiment_id="id")

        def search_runs(self, experiment, *, filter_string, max_results, order_by):
            assert experiment == ["id"]
            assert "tags.release_key = 'identity'" in filter_string
            operations.append(("read", max_results))
            return [SimpleNamespace(info=SimpleNamespace(run_id=value)) for value in run_ids[:max_results]]

    def train(*_):
        operations.append("trained")
        return "new-id"

    def publish(run):
        operations.append(("registered", run))
        return {"run_id": run}

    scope = dict(
        current_row=None, bounds=SimpleNamespace(train_through="bounded"), registry=Registry(),
        dbutils=SimpleNamespace(widgets=SimpleNamespace(get=lambda _: "exp")),
        release_key="identity", previous_release=lambda: None, train_release=train,
        published_input=lambda: ("v","p"), curation_version="v", publication_id="p",
        publish_release=publish, ML="scope", week="week",
        json=json,
        spark=SimpleNamespace(sql=lambda *args, **kwargs: SimpleNamespace(first=lambda: receipt)),
        verified_week_payload=lambda row: row,
    )
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(SOURCE),"exec"),scope)
    if run_ids in ([], [ORDERED]):
        assert scope["get_or_train"]() == receipt
        assert operations[0] == ("read", 2)
        assert operations[-1] == ("registered", ORDERED if run_ids else "new-id")
    else:
        with pytest.raises(RuntimeError, match="training candidate"):
            scope["get_or_train"]()
        assert operations == [("read", 2)]


@pytest.mark.parametrize("supplied", ["", "evaluate-only", " production", "EVALUATE_ONLY"])
def test_ml_rejects_unknown_widget_mode_before_setting_up_production(supplied):
    tree = ast.parse(SOURCE.read_text())
    index = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Expr)
                 and isinstance(node.value, ast.Call) and any(isinstance(arg, ast.Constant)
                 and arg.value == "run_mode" for arg in node.value.args))
    stop = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == "evaluation_only" for target in node.targets))
    widgets = SimpleNamespace(dropdown=lambda *_args: None, get=lambda _name: supplied)
    scope = {"dbutils": SimpleNamespace(widgets=widgets)}
    with pytest.raises(ValueError, match="Unknown Retail ML run mode"):
        exec(compile(ast.Module(body=tree.body[index:stop + 1], type_ignores=[]), str(SOURCE), "exec"), scope)


def test_model_inputs_reject_same_numeric_version_replacement(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(SOURCE.parent))
    from retail_candidate_release import table_pin

    tree = ast.parse(SOURCE.read_text())
    start = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Assign)
                 and any(isinstance(target, ast.Name) and target.id == "source_versions" for target in node.targets))
    stop = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == "CONFIG_DIGEST" for target in node.targets))
    spark = Mock()
    current_id = "12345678-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    replacement_id = "12345678-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
    observed = {"fact_orders": current_id, "dim_customers": current_id}

    def sql(query):
        if query.startswith("DESCRIBE DETAIL"):
            table = query.split(".")[-1]
            return SimpleNamespace(first=lambda: SimpleNamespace(id=observed[table], format="delta"))
        if query.startswith("DESCRIBE HISTORY"):
            return SimpleNamespace(first=lambda: SimpleNamespace(version=7))
        if query.startswith("CREATE") and "ml_input_fact_orders" in query:
            observed["fact_orders"] = replacement_id
        return None

    spark.sql.side_effect = sql
    scope = dict(spark=spark, CAT="workspace", table_pin=table_pin, curation_version="v4", publication_id="committed",
                 published_input=lambda: ("v4", "committed"))
    with pytest.raises(RuntimeError, match="feature input identity"):
        exec(compile(ast.Module(body=tree.body[start:stop], type_ignores=[]), str(SOURCE), "exec"), scope)
