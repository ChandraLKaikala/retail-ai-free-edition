"""Retention is a read-only inventory; ambiguous evidence blocks candidates."""
from types import SimpleNamespace as NS
import importlib.util
from pathlib import Path
from unittest.mock import Mock
import pytest

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

spec = importlib.util.spec_from_file_location("retention", Path(__file__).resolve().parents[1] / "scripts/review_ml_retention.py")
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)

def response(rows=None, state="SUCCEEDED", identity="statement", **manifest):
    return NS(statement_id=identity, status=NS(state=state),
              manifest=NS(**{"truncated":False,"total_row_count":len(rows or []),**manifest}),
              result=NS(data_array=rows, next_chunk_index=None))

def test_invalid_statement_identity():
    service = Mock()
    service.execute_statement.return_value = response(identity="../other")
    with pytest.raises(RuntimeError, match="identity"):
        policy.read_inventory(service, "warehouse", "SELECT 1")

def test_changed_or_malformed_poll_cancels_known_statement():
    for later in (response(identity="other"), response(state="UNKNOWN"), NS(statement_id="statement", status=None)):
        service = Mock()
        service.execute_statement.return_value = response(state="RUNNING")
        service.get_statement.return_value = later
        with pytest.raises(RuntimeError):
            policy.read_inventory(service,"warehouse","SELECT 1",clock=lambda:0,pause=lambda _:None)
        service.cancel_execution.assert_called_once_with("statement")

def test_invalid_result_metadata_and_shape():
    for result in (response([["a"]], total_row_count=True), response([["a"]], truncated=None), response(["a"])):
        service=Mock()
        service.execute_statement.return_value=result
        with pytest.raises(RuntimeError,match="incomplete"):
            policy.read_inventory(service,"warehouse","SELECT 1")
    for owner, field, value in (
        ("result", "next_chunk_internal_link", "/next"),
        ("result", "external_links", [object()]),
        ("result", "row_offset", 1),
        ("result", "chunk_index", 1),
        ("result", "row_count", 2),
        ("manifest", "total_chunk_count", 2),
        ("manifest", "total_chunk_count", 0),
    ):
        result = response([["a"]])
        setattr(getattr(result, owner), field, value)
        service.execute_statement.return_value = result
        with pytest.raises(RuntimeError, match="incomplete"):
            policy.read_inventory(service, "warehouse", "SELECT 1")


def test_inventory_row_budget(monkeypatch):
    monkeypatch.setattr(policy,"MAX_INVENTORY_ROWS",1)
    service=Mock()
    service.execute_statement.return_value=response([["a"],["b"]])
    with pytest.raises(RuntimeError,match="row budget"):
        policy.read_inventory(service,"warehouse","SELECT 1")

def test_invalid_and_duplicate_cohort_rows():
    for rows in ([["bad","1","2"]], [["2025-01-01","0","2"]], [["2025-01-01","1","2"]]*2):
        with pytest.raises(RuntimeError):
            policy.validate_cohorts(rows)

def version(status="FAILED_REGISTRATION", run="shared", version="1", created=1):
    return NS(status=status, run_id=run, version=version, created_at=created, aliases=[])

def client_for(first,second=()):
    return NS(statement_execution=None,model_versions=NS(list=lambda name: iter(first if name.endswith(".churn_model") else second)))

def test_missing_protected_lineage_fails_closed(monkeypatch):
    answers=iter([[],[[None]]])
    monkeypatch.setattr(policy,"read_inventory",lambda *args:next(answers))
    with pytest.raises(RuntimeError,match="protected model run lineage"):
        policy.review(client_for([]),"warehouse","workspace")

@pytest.mark.parametrize("versions", [[version(version="0")],[version(),version()],[version(status="UNKNOWN")],[version(run=None)],[version(created=-1)]])
def test_bad_registry_evidence_blocks_candidates(monkeypatch,versions):
    monkeypatch.setattr(policy,"read_inventory",lambda *args:[])
    with pytest.raises(RuntimeError):
        policy.review(client_for(versions),"warehouse","workspace")

def test_ready_pending_and_aliased_runs_protect_failed_artifacts(monkeypatch):
    monkeypatch.setattr(policy,"read_inventory",lambda *args:[])
    aliased=version(run="alias",version="3")
    aliased.aliases=["champion"]
    first=[version(),version(run="old",version="2"),aliased,version(run="alias",version="4")]
    second=[version(status="READY"),version(status="PENDING_REGISTRATION",run="pending",version="2")]
    assert policy.review(client_for(first,second),"warehouse","workspace")[1]==[("churn_model","2","old")]


def test_only_complete_uniquely_summarized_cohorts_reach_owner_review(monkeypatch):
    """Run the inventory query over whole cohorts, with an explicit fixture clock."""
    import sqlite3
    from datetime import date, timedelta

    with sqlite3.connect(":memory:") as db:
        db.create_function("date_add", 2, lambda d, n: (date.fromisoformat(d) + timedelta(days=n)).isoformat())
        db.create_function("date_sub", 2, lambda d, n: (date.fromisoformat(d) - timedelta(days=n)).isoformat())
        db.execute("CREATE TABLE churn_monitor_sample (feature_cutoff, model_version, customer_id, "
                   "predicted, actual, observed_through, model_run_id, scoring_run_id, scoring_publication_id)")
        db.execute("CREATE TABLE model_monitor_history (feature_cutoff, model_version, matured_sample_size, model_run_id, matured_f1)")

        def inventory(_, warehouse, statement):
            if "rows_for_review" not in statement:
                return []
            query = statement.replace("workspace.retail_ml.", "").replace("current_date()", "'2026-12-20'")
            return db.execute(query).fetchall()

        monkeypatch.setattr(policy, "read_inventory", inventory)
        for i, issue in enumerate(("valid", "partial", "duplicate summary", "wrong run", "wrong count",
                                   "duplicate customer", "early", "nonbinary", "legacy", "undated",
                                   "stale metric", "missing metric", "undefined", "false zero",
                                   "no score", "no publication", "oversized", "padded customer"), 1):
            sample = ("2025-01-01", str(i), "a", 0, 1, "2025-01-31", "run", "score", "publication")
            if issue in ("undefined", "false zero"):
                sample = (*sample[:4], 0, *sample[5:])
            other = list(sample)
            other[2] = "a" if issue == "duplicate customer" else "b"
            if issue == "partial":
                other[4] = None
            if issue == "early":
                other[5] = "2025-01-30"
            if issue == "nonbinary":
                other[4] = 2
            if issue == "legacy":
                other[6] = None
            if issue == "undated":
                other[5] = None
            if issue == "no score":
                other[7] = None
            if issue == "no publication":
                other[8] = " "
            if issue == "padded customer":
                other[2] = "a "
            samples = [sample, other]
            if issue == "oversized":
                samples.extend((*sample[:2], str(j), *sample[3:]) for j in range(999))
            db.executemany("INSERT INTO churn_monitor_sample VALUES (?,?,?,?,?,?,?,?,?)", samples)
            metric = {"stale metric": 1., "missing metric": None, "undefined": None}.get(issue, 0.)
            summary = ("2025-01-01", str(i), 1 if issue == "wrong count" else len(samples),
                       "different" if issue == "wrong run" else "run", metric)
            db.executemany("INSERT INTO model_monitor_history VALUES (?,?,?,?,?)",
                           [summary] * (2 if issue == "duplicate summary" else 1))
        assert policy.review(client_for([]), "warehouse", "workspace")[0] == [
            ("2025-01-01", "1", 2), ("2025-01-01", "13", 2)]


def test_sample_only_run_stays_protected(monkeypatch):
    import sqlite3
    with sqlite3.connect(":memory:") as db:
        for table in ("churn_predictions", "model_monitor_history", "scoring_feature_profiles", "churn_monitor_sample"):
            db.execute(f"CREATE TABLE {table} (model_run_id)")
        db.execute("CREATE TABLE verified_releases (payload)")
        db.execute("INSERT INTO churn_monitor_sample VALUES ('historical'), (NULL)")

        def inventory(_, warehouse, statement):
            if "rows_for_review" in statement:
                return []
            query = statement.replace("workspace.retail_ml.", "").replace("get_json_object", "json_extract")
            return db.execute(query).fetchall()

        monkeypatch.setattr(policy, "read_inventory", inventory)
        versions = [version(run="historical"), version(run="unreferenced", version="2")]
        assert policy.review(client_for(versions), "warehouse", "workspace")[1] == [
            ("churn_model", "2", "unreferenced")
        ]


@pytest.mark.parametrize("owner,field,bad", [
    ("result", "row_offset", False), ("result", "chunk_index", 0.0),
    ("result", "row_count", True), ("manifest", "total_chunk_count", True),
    ("result", "next_chunk_internal_link", ""),
])
def test_noninteger_and_malformed_pagination_cannot_certify_no_model_references(owner, field, bad):
    service = Mock()
    result = response([["model-run"]])
    setattr(getattr(result, owner), field, bad)
    service.execute_statement.return_value = result
    with pytest.raises(RuntimeError, match="incomplete"):
        policy.read_inventory(service, "warehouse", "SELECT 1")


def test_inventory_limits_warehouse_result_and_cancels_overlong_execution(monkeypatch):
    monkeypatch.setattr(policy, "MAX_INVENTORY_ROWS", 8)
    service = Mock()
    service.execute_statement.return_value = response([])
    assert policy.read_inventory(service, "warehouse", "SELECT 1") == []
    assert service.execute_statement.call_args.kwargs["row_limit"] == 9

    service.execute_statement.return_value = response([["run"]])
    ticks = iter([0, 91])
    with pytest.raises(TimeoutError, match="polling budget"):
        policy.read_inventory(service, "warehouse", "SELECT 1", clock=lambda: next(ticks))


@pytest.mark.parametrize("field,value", [
    ("catalog_name", "other"), ("schema_name", "different"), ("model_name", "segmentation_model"),
    ("version", 2**63), ("version", "9" * 23),
])
def test_wrong_registry_identity_cannot_nominate_failed_version(monkeypatch, field, value):
    monkeypatch.setattr(policy, "read_inventory", lambda *_: [])
    failed = version()
    setattr(failed, field, value)
    with pytest.raises(RuntimeError):
        policy.review(client_for([failed]), "warehouse", "workspace")
