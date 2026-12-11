import ast
from pathlib import Path
import re
import time
from types import SimpleNamespace
import pytest

def helper():
    tree = ast.parse((Path(__file__).resolve().parents[1] / "scripts/smoke_score_publication.py").read_text(encoding="utf-8"))
    nodes = [n for n in tree.body if getattr(n,"name",None) in {"UncertainStatement","execute_smoke_statement"}]
    scope = {"time":time,"re":re}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"<smoke>","exec"),scope)
    return scope

def test_timeout_cancels_known_statement():
    scope = helper()
    now = [0]
    ident = "a"*32
    cancelled = []
    def sleep(seconds): now[0] += 121
    api = SimpleNamespace(execute_statement=lambda **kw: SimpleNamespace(statement_id=ident,status=SimpleNamespace(state="RUNNING")),
                          cancel_execution=cancelled.append)
    with pytest.raises(scope["UncertainStatement"]):
        scope["execute_smoke_statement"](api,"warehouse","SELECT 1",clock=lambda:now[0],pause=sleep)
    assert cancelled == [ident]

def test_expected_failure_requires_injected_error():
    scope = helper()
    response = SimpleNamespace(statement_id="a"*32,result=None,status=SimpleNamespace(state="FAILED",error=SimpleNamespace(message="permission denied")))
    api = SimpleNamespace(execute_statement=lambda **kw: response)
    with pytest.raises(RuntimeError,match="other than"):
        scope["execute_smoke_statement"](api,"warehouse","fixture","FAILED")
    response.status.error.message = "injected score failure"
    assert scope["execute_smoke_statement"](api,"warehouse","fixture","FAILED") == []
