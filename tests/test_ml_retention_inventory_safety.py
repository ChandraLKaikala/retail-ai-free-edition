"""Retention is a read-only inventory; ambiguous evidence blocks candidates."""
from types import SimpleNamespace as NS
import importlib.util
from pathlib import Path
from unittest.mock import Mock
import pytest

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
    result=response([["a"]])
    result.result.next_chunk_internal_link="/next"
    service.execute_statement.return_value=result
    with pytest.raises(RuntimeError,match="incomplete"):
        policy.read_inventory(service,"warehouse","SELECT 1")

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
