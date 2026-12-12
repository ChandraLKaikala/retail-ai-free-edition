"""Behavior for ambiguous interrupted weekly release recovery."""
import ast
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
        return {}

    scope = dict(
        current_row=None, bounds=SimpleNamespace(train_through="bounded"), registry=Registry(),
        dbutils=SimpleNamespace(widgets=SimpleNamespace(get=lambda _: "exp")),
        release_key="identity", previous_release=lambda: None, train_release=train,
        published_input=lambda: ("v","p"), curation_version="v", publication_id="p",
        publish_release=publish, ML="scope", week="week",
        json=SimpleNamespace(dumps=lambda _: "{}"),
        spark=SimpleNamespace(sql=lambda *args, **kwargs: SimpleNamespace(first=lambda: "receipt")),
        verified_week_payload=lambda row: row,
    )
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(SOURCE),"exec"),scope)
    if run_ids in ([], [ORDERED]):
        assert scope["get_or_train"]() == "receipt"
        assert operations[0] == ("read", 2)
        assert operations[-1] == ("registered", ORDERED if run_ids else "new-id")
    else:
        with pytest.raises(RuntimeError, match="training candidate"):
            scope["get_or_train"]()
        assert operations == [("read", 2)]
