import ast
from pathlib import Path
from runpy import run_path
import re
import time
from types import SimpleNamespace
import pytest

def helper():
    tree = ast.parse((Path(__file__).resolve().parents[1] / "scripts/smoke_score_publication.py").read_text(encoding="utf-8"))
    nodes = [n for n in tree.body if getattr(n,"name",None) in {"UncertainStatement","execute_smoke_statement"}]
    scope = {"time":time,"re":re}
    scope.update(run_path(str(Path(__file__).resolve().parents[1] / "scripts/warehouse_inline_rows.py")))
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"<smoke>","exec"),scope)
    return scope

def test_timeout_cancels_known_statement():
    scope = helper()
    now = [0]
    ident = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    cancelled = []
    def sleep(seconds): now[0] += 121
    api = SimpleNamespace(execute_statement=lambda **kw: SimpleNamespace(statement_id=ident,status=SimpleNamespace(state="RUNNING")),
                          cancel_execution=cancelled.append)
    with pytest.raises(scope["UncertainStatement"]):
        scope["execute_smoke_statement"](api,"warehouse","SELECT 1",clock=lambda:now[0],pause=sleep)
    assert cancelled == [ident]

def test_expected_failure_requires_injected_error():
    scope = helper()
    response = SimpleNamespace(statement_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",result=None,status=SimpleNamespace(state="FAILED",error=SimpleNamespace(message="permission denied")))
    api = SimpleNamespace(execute_statement=lambda **kw: response)
    with pytest.raises(RuntimeError,match="other than"):
        scope["execute_smoke_statement"](api,"warehouse","fixture","FAILED")
    response.status.error.message = "injected score failure"
    assert scope["execute_smoke_statement"](api,"warehouse","fixture","FAILED") == []


@pytest.mark.parametrize("receipt", [
    {"statement_id": "a" * 32},
    {"manifest": SimpleNamespace(truncated=True)},
    {"manifest": SimpleNamespace(truncated=False, total_row_count=2)},
    {"result": SimpleNamespace(data_array=[["old"]], next_chunk_index=1)},
    {"result": SimpleNamespace(data_array=[["old"]], row_offset=1)},
    {"manifest": SimpleNamespace(truncated=False, total_chunk_count=0)},
    {"manifest": SimpleNamespace(truncated=0)},
    {"result": SimpleNamespace(data_array=[["old"]], row_count=True)},
    {"result": SimpleNamespace(data_array=[["old"]], chunk_index=0.0)},
    {"result": SimpleNamespace(data_array=[[{}]])},
])
def test_immediate_receipt_must_have_valid_identity_and_complete_readback(receipt):
    scope = helper()
    fields = {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
              "status": SimpleNamespace(state="SUCCEEDED"),
              "result": SimpleNamespace(data_array=[["old"]]),
              **receipt}
    api = SimpleNamespace(execute_statement=lambda **kw: SimpleNamespace(**fields))
    with pytest.raises(RuntimeError):
        scope["execute_smoke_statement"](api, "warehouse", "fixture")


def test_sql_text_in_unrelated_error_does_not_certify_injected_failure():
    scope = helper()
    response = SimpleNamespace(statement_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                               result=None, status=SimpleNamespace(state="FAILED", error=SimpleNamespace(
                                   message="Syntax error near raise_error('injected score failure')")))
    api = SimpleNamespace(execute_statement=lambda **kw: response)
    with pytest.raises(RuntimeError, match="other than"):
        scope["execute_smoke_statement"](api, "warehouse", "fixture", "FAILED")
    response.status.error.message = "[USER_RAISED_EXCEPTION] injected score failure SQLSTATE: P0001"
    assert scope["execute_smoke_statement"](api, "warehouse", "fixture", "FAILED") == []


def test_terminal_smoke_reply_after_deadline_cannot_certify_success():
    scope = helper()
    response = SimpleNamespace(statement_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                               status=SimpleNamespace(state="SUCCEEDED"))
    api = SimpleNamespace(execute_statement=lambda **kw: response)
    ticks = iter([0, 121])
    with pytest.raises(TimeoutError):
        scope["execute_smoke_statement"](api, "warehouse", "fixture", clock=lambda: next(ticks))


@pytest.mark.parametrize("replaced", ["active", "stage", None])
def test_replaced_smoke_table_is_never_overwritten_or_dropped(monkeypatch, replaced):
    import sys
    from unittest.mock import Mock

    root = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(root / "scripts"))
    monkeypatch.setitem(sys.modules, "databricks.sdk", SimpleNamespace(WorkspaceClient=None))
    check = run_path(str(root / "scripts/smoke_score_publication.py"))["check"]
    client = Mock()
    statements = []
    reads = {}

    def observe(table):
        role = table.rsplit("_", 1)[1]
        reads[role] = reads.get(role, 0) + 1
        identity = "replacement" if role == replaced and reads[role] > 1 else role
        return SimpleNamespace(table_id=identity)

    def sql(_, warehouse, query, expected="SUCCEEDED"):
        statements.append(query)
        if query.startswith("DESCRIBE"):
            return [["0"]]
        if query.startswith("SELECT"):
            return [["old", "2"]]

    client.tables.get.side_effect = observe
    check.__globals__.update(execute_smoke_statement=sql, output_queries=lambda _: {})
    if replaced:
        with pytest.raises(RuntimeError, match="identity"):
            check(client, "warehouse")
        assert not any(q.startswith("INSERT") or q.startswith("DROP") and q.endswith("_" + replaced)
                       for q in statements)
    else:
        check(client, "warehouse")
        assert len([q for q in statements if q.startswith("DROP")]) == 2
