"""Exercise production release selection with a bounded MLflow rejection inventory."""
import ast
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from types import SimpleNamespace as NS

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
NOW = datetime(2026, 12, 17, 4, tzinfo=timezone.utc)


def fixture():
    names = {"get_or_train", "select_release", "AmbiguousTrainingCandidate",
             "rejection_scope", "weekly_rejection", "rejection_code", "classify_release_fallback"}
    nodes = [node for node in ast.parse(SOURCE.read_text()).body if getattr(node, "name", "") in names]
    previous = {"churn_model":{"version":"15", "run_id":"incumbent"}}
    registry = NS(get_experiment_by_name=lambda _: NS(experiment_id="exp"))
    scope = dict(current_row=None, previous_release=lambda: previous,
                 week=NOW.date()-timedelta(days=3), started=NOW,
                 CAT="workspace", CONFIG_DIGEST="a"*64, hashlib=hashlib, json=json, re=re,
                 bounds=NS(train_through=NOW.date()), registry=registry, timedelta=timedelta,
                 dbutils=NS(widgets=NS(get=lambda _: "exp")), finished_training_candidate=lambda _: None,
                 train_release=lambda *_: pytest.fail("retrained after completed rejection"))
    exec(compile(ast.Module(nodes,type_ignores=[]), str(SOURCE), "exec"),scope)
    return scope, previous


def rejection(scope, previous):
    key = scope["rejection_scope"](previous)
    ts = int((NOW - timedelta(days=2)).timestamp()*1000)
    return NS(info=NS(run_id="123abc",status="FINISHED",start_time=ts,end_time=ts+1000),
              data=NS(tags={"weekly_rejection":key, "promotion_gate":"rejected", "rejection_code":"two_class"}))


def test_next_day_reuses_only_verified_incumbent_after_rejection():
    scope, previous = fixture()
    row = rejection(scope, previous)
    def search(ids, *, filter_string, max_results, order_by):
        assert ids == ["exp"] and max_results == 2
        assert "tags.weekly_rejection = '" + row.data.tags["weekly_rejection"] + "'" in filter_string
        assert "attributes.status = 'FINISHED'" in filter_string
        return [row]
    scope["registry"].search_runs = search
    loaded = []
    chosen, _, reason = scope["select_release"](scope["get_or_train"],scope["previous_release"],loaded.append)
    assert chosen == previous and loaded == [previous]
    assert "two_class" in reason and "123abc" in reason
    with pytest.raises(IOError):
        scope["select_release"](scope["get_or_train"],scope["previous_release"],
                                lambda _: (_ for _ in ()).throw(IOError("bad prior artifacts")))


def test_rejection_scope_is_week_policy_catalog_and_incumbent_specific():
    scope, previous = fixture()
    key = scope["rejection_scope"](previous)
    assert key != scope["rejection_scope"]({"churn_model":{"version":"16"}})
    for name, alternate in (("week",scope["week"]+timedelta(days=7)),("CAT","other"),("CONFIG_DIGEST","b"*64)):
        original = scope[name]
        scope[name] = alternate
        assert scope["rejection_scope"](previous) != key
        scope[name] = original


@pytest.mark.parametrize("fault",["duplicate","foreign","future","old","incomplete","reason","accepted","overlap","release_key","release_metadata"])
def test_bad_rejection_inventory_fails_closed(fault):
    scope, previous = fixture()
    row = rejection(scope, previous)
    rows = [row]
    if fault == "duplicate":
        rows.append(row)
    elif fault == "foreign":
        row.data.tags["weekly_rejection"] = "other"
    elif fault == "future":
        row.info.end_time = int((NOW+timedelta(days=1)).timestamp()*1000)
    elif fault == "old":
        row.info.start_time = int((NOW-timedelta(days=8)).timestamp()*1000)
    elif fault == "incomplete":
        row.info.status = "FAILED"
    elif fault == "reason":
        row.data.tags["rejection_code"] = "service_error"
    elif fault == "accepted":
        row.data.tags["promotion_gate"] = "passed"
    elif fault in ("release_key","release_metadata"):
        row.data.tags[fault] = "conflict"
    elif fault == "overlap":
        scope["finished_training_candidate"] = lambda _: "approved"
    scope["registry"].search_runs = lambda *a,**kw: rows
    with pytest.raises(scope["AmbiguousTrainingCandidate"]):
        scope["select_release"](scope["get_or_train"],scope["previous_release"],dict)


def test_transient_failure_does_not_suppress_training():
    scope, _ = fixture()
    scope["registry"].search_runs = lambda *a,**kw: []
    class TrainingAttempt(Exception):
        pass
    def retry(*args):
        raise TrainingAttempt
    scope["train_release"] = retry
    with pytest.raises(TrainingAttempt):
        scope["get_or_train"]()
