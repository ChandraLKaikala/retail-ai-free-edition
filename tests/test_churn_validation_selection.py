"""Exercise the production selection block without importing Databricks."""
import ast
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
TREE = ast.parse(SOURCE.read_text())


def select(*scores):
    fn = next(n for n in TREE.body if getattr(n, "name", "") == "train_release")
    start = next(i for i,n in enumerate(fn.body) if isinstance(n,ast.Assign) and getattr(n.targets[0], "id", "") == "candidates")
    end = next(i for i,n in enumerate(fn.body) if isinstance(n,ast.Assign) and getattr(n.targets[0], "id", "") == "churn_algorithm_name")
    helpers = [n for n in TREE.body if getattr(n, "name", "") == "validation_rank"]
    validation = object()
    def metrics(model, frame):
        assert frame is validation
        return scores[model.idx]
    scope = dict(models_to_compare=[NS(idx=i,fit=lambda *_: None) for i in range(len(scores))],
                 validation=validation, CHURN_FEAT="features",
                 churn_metrics=metrics)
    class Frame(dict):
        churn_label = []
    scope["train"] = Frame(features=[])
    exec(compile(ast.Module(body=helpers+fn.body[start:end],type_ignores=[]),str(SOURCE),"exec"),scope)
    return scope["churn"].idx


def rates(tp,tn,fp,fn):
    return dict(tp=tp,tn=tn,fp=fp,fn=fn,f1=2*tp/(2*tp+fp+fn),
                balanced_accuracy=(tp/(tp+fn)+tn/(tn+fp))/2)


def test_majority_only_f1_winner_cannot_displace_a_two_class_fit():
    majority = rates(90,0,10,0)
    useful = rates(77,8,2,13)
    assert majority["f1"] > useful["f1"]
    assert select(majority,useful) == 1
    assert select(useful,majority) == 0


def test_below_chance_candidate_does_not_win_by_majority_f1():
    assert select(rates(80,1,9,10),rates(65,7,3,25)) == 1


def test_rank_by_f1_within_qualified_candidates_and_keep_deterministic_ties():
    assert select(rates(73,9,1,17),rates(85,6,4,5)) == 1
    assert select(rates(73,9,1,17),rates(73,9,1,17)) == 0


class Matrix(list):
    dtype = NS(kind="f")

    @property
    def shape(self):
        return len(self), len(self[0]) if self else 0

    def __getitem__(self, key):
        if isinstance(key, tuple):
            return [row[key[1]] for row in self[key[0]]]
        return super().__getitem__(key)


def probabilities(classes, pairs):
    import math
    scope = {"math": math}
    node = next(n for n in TREE.body if getattr(n,"name","") == "checked_probabilities")
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(SOURCE),"exec"),scope)
    return scope["checked_probabilities"](NS(classes_=classes),Matrix(pairs),1)


@pytest.mark.parametrize("classes,rows", [
    ([1,0],[[.1,.9]]), ([0,2],[[.1,.9]]), ([0,1],[]), ([0,1],[[1.]]),
    ([0,1],[[.1,.8,.1]]), ([0,1],[[.1,.9],[.1,.9]]), ([0,1],[[.6,.9]]),
    ([0,1],[[float("nan"),.9]]), ([0,1],[[-.1,1.1]]), ([0,1],[[float("inf"),.9]]),
])
def test_invalid_binary_outputs_are_rejected(classes,rows):
    with pytest.raises(ValueError,match="class probabilities"):
        probabilities(classes,rows)


def test_positive_probability_is_returned_without_rounding():
    assert probabilities([0,1],[[.21111,.78889]]) == [.78889]
