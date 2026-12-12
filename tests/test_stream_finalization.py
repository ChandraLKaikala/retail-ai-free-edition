"""Interrupt the actual AvailableNow finalizer at each write boundary."""
import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

NOTEBOOK = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py"


def load_finalizer(run, report, finish, failed, start=lambda: None):
    nodes = ast.parse(NOTEBOOK.read_text()).body
    node = next(item for item in nodes if isinstance(item, ast.FunctionDef) and item.name == "run_and_finalize")
    scope = dict(start_stream_receipt=start, run_available_now=run, collect_committed_stream_rows=lambda: 42, write_stream_summary=report,
                 mark_stream_succeeded=finish, mark_stream_failed=failed)
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(NOTEBOOK),"exec"),scope)
    return scope["run_and_finalize"]


@pytest.mark.parametrize("failed_phase", ["stream", "report", "completion", None])
def test_finalization_never_leaves_a_failed_attempt_or_summary_successful(failed_phase):
    events = []
    status = {"stream_receipt": "RUNNING"}
    def run():
        events.append("stream")
        if failed_phase == "stream":
            raise RuntimeError("stream failed")
    def report(state, rows):
        events.append(("summary", state))
        status["run_summary"] = state
        if state == "SUCCEEDED" and failed_phase == "report":
            raise RuntimeError("summary acknowledgement lost")
        assert rows == (0 if failed_phase == "stream" else 42)
    def finish(rows):
        events.append("completion")
        if failed_phase == "completion":
            raise RuntimeError("completion write failed")
        status["stream_receipt"] = "SUCCEEDED"
    def failed():
        events.append("failed")
        status["stream_receipt"] = "FAILED"
    execute = load_finalizer(run, report, finish, failed)
    if failed_phase:
        with pytest.raises(RuntimeError):
            execute()
        assert status == {"stream_receipt": "FAILED", "run_summary": "FAILED"}
    else:
        execute()
        assert status == {"stream_receipt": "SUCCEEDED", "run_summary": "SUCCEEDED"}


def test_recovery_preserves_successful_receipt_when_ack_is_lost():
    store = {"value": "RUNNING"}
    def finish(_):
        store["value"] = "SUCCEEDED"
        raise RuntimeError("lost completion acknowledgement")
    def failed():
        # The real UPDATE only matches RUNNING and readback returns the exact terminal state.
        return store["value"]
    records = []
    execute = load_finalizer(lambda: None, lambda state, _: records.append(state), finish, failed)
    execute()
    assert store["value"] == "SUCCEEDED"
    assert records == ["SUCCEEDED"]


def test_stream_start_receipt_write_acknowledgement_loss_is_reconciled():
    status = {"stream_receipt": None}
    def start():
        status["stream_receipt"] = "RUNNING"
        raise RuntimeError("lost start acknowledgement")
    def summary(state, rows):
        assert rows == 0
        status["run_summary"] = state
    def failed():
        assert status["stream_receipt"] == "RUNNING"
        status["stream_receipt"] = "FAILED"
        return status["stream_receipt"]

    stream, finish = Mock(), Mock()
    execute = load_finalizer(stream, summary, finish, failed, start)
    with pytest.raises(RuntimeError, match="lost start acknowledgement"):
        execute()
    stream.assert_not_called()
    finish.assert_not_called()
    assert status == {"stream_receipt": "FAILED", "run_summary": "FAILED"}


def test_target_setup_failure_does_not_open_a_stream_receipt():
    nodes = ast.parse(NOTEBOOK.read_text()).body
    start = next(i for i, node in enumerate(nodes) if isinstance(node, ast.Assign)
                 and ast.unparse(node.targets[0]) == "execution_identity")
    end = next(i for i, node in enumerate(nodes) if isinstance(node, ast.Assign)
               and ast.unparse(node.targets[0]) == "bronze_table")
    calls = []
    def sql(statement, args=None):
        calls.append(statement)
        if "CREATE TABLE" in statement:
            raise PermissionError("fixture cannot create streaming target")
    scope = dict(spark=SimpleNamespace(sql=sql), WORKFLOW_RUN_ID="1", RUN_ID="attempt",
                 CHECKPOINT_ID="checkpoint", executions_table="executions", CAT="workspace")
    with pytest.raises(PermissionError, match="streaming target"):
        exec(compile(ast.Module(body=nodes[start:end], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    assert len(calls) == 1 and "CREATE TABLE" in calls[0]
