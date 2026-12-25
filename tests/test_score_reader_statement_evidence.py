"""Exercise score-reader SQL transport with generated receipts."""
import ast
from pathlib import Path
from runpy import run_path
import re
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest


def helper():
    path = Path(__file__).resolve().parents[1] / "scripts/prepare_score_readers.py"
    tree = ast.parse(path.read_text())
    fn = next(node for node in tree.body if getattr(node, "name", None) == "execute_reader_statement")
    scope = {"re": re, "time": NS(monotonic=lambda: 0, sleep=lambda _: None)}
    scope.update(run_path(str(Path(__file__).resolve().parents[1] / "scripts/warehouse_inline_rows.py")))
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(path), "exec"), scope)
    return scope["execute_reader_statement"]


IDENTITY = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
OTHER = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"


def reply(state, identity=IDENTITY, manifest=None, result=None):
    return NS(statement_id=identity, status=NS(state=NS(value=state)), manifest=manifest, result=result)


def result(**changes):
    return NS(**({"data_array": [["1"]], "next_chunk_index": None, "next_chunk_internal_link": None,
                 "external_links": None, "row_offset": 0, "chunk_index": 0, "row_count": 1} | changes))


def manifest(**changes):
    return NS(**({"truncated": False, "total_chunk_count": 1, "total_row_count": 1} | changes))


def test_poll_never_trusts_a_different_statement_and_cancels_original_only():
    api = Mock()
    api.execute_statement.return_value = reply("PENDING")
    api.get_statement.return_value = reply("SUCCEEDED", OTHER, manifest(), result())
    with pytest.raises(RuntimeError, match="identity changed"):
        helper()(api, "warehouse", "SELECT 1")
    api.get_statement.assert_called_once_with(IDENTITY)
    api.cancel_execution.assert_called_once_with(IDENTITY)


def test_poll_timeout_does_not_fetch_again_after_expiring_and_cancels_receipt():
    api = Mock()
    api.execute_statement.return_value = reply("RUNNING")
    clock = iter((0, 1, 2, 180))
    with pytest.raises(RuntimeError, match="uncertain"):
        helper()(api, "warehouse", "SELECT 1", clock=lambda: next(clock))
    api.get_statement.assert_not_called()
    api.cancel_execution.assert_called_once_with(IDENTITY)


@pytest.mark.parametrize("evidence", [
    reply("SUCCEEDED", "invalid"),
    reply("SUCCEEDED", manifest=manifest(truncated=True), result=result()),
    reply("SUCCEEDED", manifest=manifest(total_row_count=2), result=result()),
    reply("SUCCEEDED", manifest=manifest(), result=result(next_chunk_index=1)),
    reply("SUCCEEDED", manifest=manifest(), result=result(row_offset=1)),
    reply("SUCCEEDED", manifest=manifest(total_chunk_count=0), result=result()),
    reply("SUCCEEDED", manifest=manifest(total_row_count=True), result=result()),
    reply("SUCCEEDED", manifest=manifest(truncated=0), result=result()),
    reply("SUCCEEDED", manifest=manifest(), result=result(row_offset=False)),
    reply("SUCCEEDED", manifest=manifest(), result=result(data_array={"broken": ["1"]})),
])
def test_terminal_success_does_not_certify_malformed_or_partial_results(evidence):
    api = Mock()
    api.execute_statement.return_value = evidence
    with pytest.raises(RuntimeError):
        helper()(api, "warehouse", "SELECT 1")
    api.cancel_execution.assert_not_called()


def test_valid_single_row_and_empty_ddl_receipts():
    api = Mock()
    api.execute_statement.side_effect = [
        reply("SUCCEEDED", manifest=manifest(), result=result()), reply("SUCCEEDED"),
    ]
    execute = helper()
    assert execute(api, "warehouse", "SELECT 1") == [["1"]]
    assert execute(api, "warehouse", "CREATE VIEW fixture AS SELECT 1") == []


def test_terminal_reply_after_deadline_does_not_authorize_further_steps():
    api = Mock()
    api.execute_statement.return_value = reply("RUNNING")
    api.get_statement.return_value = reply("SUCCEEDED", manifest=manifest(), result=result())
    ticks = iter([0, 1, 2, 3, 185])
    with pytest.raises(TimeoutError):
        helper()(api, "warehouse", "SELECT 1", clock=lambda: next(ticks))
    api.cancel_execution.assert_not_called()


def seed_checks():
    import sqlite3

    path = Path(__file__).resolve().parents[1] / "scripts/prepare_score_readers.py"
    nodes = [node for node in ast.parse(path.read_text()).body
             if getattr(node, "name", None) in {"seed_required", "validate_seed"}]
    scope = {"re": re}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), scope)

    class CountIf:
        def __init__(self):
            self.total = 0

        def step(self, predicate):
            self.total += bool(predicate)

        def finalize(self):
            return self.total

    db = sqlite3.connect(":memory:")
    db.create_aggregate("count_if", 1, CountIf)
    db.execute("CREATE TABLE scores(customer_id, scoring_run_id, segment_label, model_run_id, scored_at, cluster)")
    db.execute("INSERT INTO scores VALUES ('a', 'old', 'low', 'run', 1, 1), ('b', ' ', 'high', 'run', 1, 2)")
    db.execute("CREATE TABLE legacy(customer_id, segment_id, segment_label, model_run_id, scored_at)")
    db.execute("INSERT INTO legacy VALUES ('a', 1, 'low', 'run', 1), ('b', 2, 'high', 'run', 1)")
    return db, scope


def test_blank_legacy_generation_is_missing_not_a_second_run():
    db, scope = seed_checks()
    with db:
        sql = lambda query: db.execute(query).fetchall()
        checks = scope["seed_required"]
        assert checks(sql, "scores", {"scoring_run_id", "segment_label"}) == ([], True)
        db.execute("UPDATE scores SET scoring_run_id='new' WHERE customer_id='b'")
        with pytest.raises(RuntimeError):
            checks(sql, "scores", {"scoring_run_id", "segment_label"})


def test_unmatched_legacy_segment_blocks_reader_migration():
    db, scope = seed_checks()
    with db:
        sql = lambda query: db.execute(query.replace("<=>", " IS ")).fetchall()
        scope["validate_seed"](sql, "scores", "legacy", set())
        db.execute("INSERT INTO legacy VALUES ('c', 1, 'low', 'run', 1)")
        with pytest.raises(RuntimeError):
            scope["validate_seed"](sql, "scores", "legacy", set())
