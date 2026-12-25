"""Fail-closed Spark file receipt checks; no Databricks credentials needed."""
import json
from pathlib import Path
import runpy

import pytest

POLICY = runpy.run_path(str(Path(__file__).resolve().parents[1]
                            / "RetailAI_EndToEnd_Lakehouse/retail_stream_policy.py"))
offset = POLICY["committed_source_offset"]
processed = POLICY["processed_landing_files"]


def receipt(path="/landing/a.json", batch=0):
    return json.dumps({"path": path, "batchId": batch})


def read(lines):
    return lambda _: "v1\n" + "\n".join(lines)


def test_duplicate_json_keys_and_nonobject_receipts_fail_closed():
    for raw in ('{"logOffset":0,"logOffset":1}', '[]'):
        with pytest.raises(ValueError):
            offset("v1\n{}\n" + raw)
    for raw in ('{"path":"/landing/a.json","path":"/landing/b.json","batchId":0}', 'null'):
        with pytest.raises(ValueError):
            processed(0, ["0"], read([raw]))


def test_source_offset_metadata_must_be_valid_object():
    for raw in ("invalid", "[]", '{"a":1,"a":2}'):
        with pytest.raises(ValueError):
            offset("v1\n" + raw + '\n{"logOffset":0}')
    assert offset('v1\n{}\n{"logOffset":0}') == 0


def test_numeric_and_compacted_log_receipts_match_log_boundary():
    for name, batch in (("1.compact", 2), ("2", 0)):
        logs = {"1.compact": "v1\n" + receipt(batch=0),
                "2": "v1\n" + receipt("/landing/b.json", 2)}
        logs[name] = "v1\n" + receipt(batch=batch)
        with pytest.raises(ValueError, match="invalid source entry"):
            processed(2, logs, logs.__getitem__)


def test_rejects_ambiguous_or_foreign_uri():
    for path in ("https://other/landing/a.json", "dbfs://other/landing/a.json",
                 "dbfs:/landing/a.json?query=1", "dbfs:/landing/a.json#fragment",
                 "landing/a.json"):
        with pytest.raises(ValueError, match="landing path"):
            processed(0, ["0"], read([receipt(path)]))


def test_rejects_traversal_and_unsafe_decoded_path_without_expected_parent():
    for path in ("/landing/../landing/a.json", "/landing/%2e%2e/a.json",
                 "/landing/%00a.json", "/landing/%5ca.json", "/landing/./a.json"):
        with pytest.raises(ValueError, match="expected landing"):
            processed(0, ["0"], read([receipt(path)]))


def test_duplicate_receipt_even_for_same_path_is_ambiguous():
    with pytest.raises(ValueError, match="Ambiguous landing"):
        processed(0, ["0"], read([receipt(), receipt()]))


def test_receipt_budget_is_enforced_before_processing_more_records():
    globals_dict = processed.__globals__
    previous = globals_dict["MAX_SOURCE_RECEIPTS"]
    try:
        globals_dict["MAX_SOURCE_RECEIPTS"] = 2
        with pytest.raises(ValueError, match="receipt budget"):
            processed(0, ["0"], read([receipt("/landing/" + str(i) + ".json") for i in range(3)]))
    finally:
        globals_dict["MAX_SOURCE_RECEIPTS"] = previous


def test_maintenance_requires_a_unique_aligned_terminal_checkpoint():
    from types import SimpleNamespace

    def files(*names):
        return [SimpleNamespace(name=name) for name in names]

    validate = POLICY["certified_checkpoint_end"]
    assert validate(files("_metadata", "2", "3"), files("3")).name == "3"
    for commits, offsets in (
        (files("2"), files("3")), (files("3"), files("2")),
        (files("3", "03"), files("3")), (files("3"), files("3", "3")),
        (files(), files("3")), (files("3"), files()),
    ):
        with pytest.raises(ValueError):
            validate(commits, offsets)


def test_current_stream_receipt_cannot_reuse_a_stale_or_ambiguous_attempt():
    from datetime import datetime, timedelta
    from types import SimpleNamespace

    start = datetime(2026, 12, 10, 12)
    generation = "a" * 32
    validate = POLICY["verified_stream_attempt"]
    fields = dict(invocation_id="b" * 32, checkpoint_id=generation, status="SUCCEEDED",
                  started_at=start, finished_at=start + timedelta(seconds=1),
                  attempt_at=start, rows_written=0)
    valid = SimpleNamespace(**fields)
    older = SimpleNamespace(**{**fields, "invocation_id": "c" * 32, "attempt_at": start - timedelta(seconds=5)})
    assert validate([valid], generation)
    assert validate([valid, older], generation)
    assert not validate([valid, valid], generation)
    assert not validate([valid], "c" * 32)
    for change in ({"status": "RUNNING"}, {"finished_at": None}, {"rows_written": -1},
                   {"finished_at": start - timedelta(seconds=1)}, {"invocation_id": "invalid"}):
        assert not validate([SimpleNamespace(**{**fields, **change}), older], generation)


def test_execution_receipt_rejects_future_and_contradictory_timestamps():
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
    generation = "a" * 32
    validate = POLICY["verified_stream_attempt"]
    start = now - timedelta(seconds=10)
    fields = dict(invocation_id="b" * 32, checkpoint_id=generation, status="SUCCEEDED",
                  started_at=start.replace(tzinfo=None), finished_at=now,
                  attempt_at=start, rows_written=1)
    assert validate([SimpleNamespace(**fields)], generation, now=now)
    for updates in (
        {"finished_at": now + timedelta(microseconds=1)},
        {"started_at": now + timedelta(seconds=1), "finished_at": now + timedelta(seconds=2)},
        {"attempt_at": now}, {"attempt_at": None}, {"finished_at": "not a timestamp"},
    ):
        assert not validate([SimpleNamespace(**{**fields, **updates})], generation, now=now)
    older_same_identity = SimpleNamespace(**{**fields, "attempt_at": start - timedelta(seconds=1)})
    assert not validate([SimpleNamespace(**fields), older_same_identity], generation, now=now)


def test_source_logs_reject_noncanonical_numeric_aliases():
    for name in ("00", "00.compact"):
        with pytest.raises(ValueError, match="Ambiguous"):
            processed(0, [name], lambda _: "v1")


@pytest.mark.parametrize("path", ["/landing/a.json?", "/landing/a.json#", " /landing/a.json",
                                  "/landing/a\t.json", "/landing/a\n.json", "/landing/%xa.json",
                                  "///landing/a.json", "/landing//a.json"])
def test_source_paths_reject_aliases_before_path_normalization(path):
    with pytest.raises(ValueError, match="landing"):
        processed(0, ["0"], read([receipt(path)]), expected_parent="/landing")


def test_valid_percent_quoted_path_round_trips_after_one_decode():
    assert processed(0, ["0"], read([receipt("dbfs:/landing/a%23b%3F.json")]),
                     expected_parent="/landing") == {"a#b?.json"}


@pytest.mark.parametrize("field,value", [("batchTimestampMs", False), ("batchTimestampMs", -1),
                                          ("batchWatermarkMs", 2**63), ("batchTimestampMs", 12.5),
                                          ("batchWatermarkMs", float(2**53)), ("conf", [])])
def test_known_offset_sequence_fields_must_match_their_schema(field, value):
    with pytest.raises(ValueError, match="offset-sequence"):
        offset("v1\n" + json.dumps({field: value}) + '\n{"logOffset":0}')


def test_spark_long_offsets_cannot_be_certified_outside_the_type():
    from types import SimpleNamespace

    overflow = 2**63
    with pytest.raises(ValueError, match="committed"):
        offset(f'v1\n{{}}\n{{"logOffset":{overflow}}}')
    with pytest.raises(ValueError, match="Invalid committed"):
        processed(overflow, [], read([]))
    with pytest.raises(ValueError, match="Ambiguous"):
        processed(0, [f"{overflow}.compact"], read([]))
    with pytest.raises(ValueError, match="Ambiguous"):
        POLICY["certified_checkpoint_end"]([SimpleNamespace(name=str(overflow))], [])


def test_checkpoint_directory_cannot_certify_a_terminal_log_file():
    from types import SimpleNamespace

    file = SimpleNamespace(name="7", isDir=lambda: False)
    directory = SimpleNamespace(name="7/", isDir=lambda: True)
    assert POLICY["certified_checkpoint_end"]([file], [file]) is file
    for commits, offsets in (([directory, file], [file]), ([file], [directory, file])):
        with pytest.raises(ValueError, match="directory"):
            POLICY["certified_checkpoint_end"](commits, offsets)


def test_source_log_directory_cannot_be_ignored_as_an_unrelated_entry():
    for filename in ("0/", "0.compact/"):
        with pytest.raises(ValueError, match="directory"):
            processed(0, ["0", filename], read([receipt()]))


@pytest.mark.parametrize("value", ["0", "001", "١٢٣", str(2**63), " 42", "42 ", "{{job.run_id}}"])
def test_stream_and_validator_reject_noncanonical_workflow_identity(value):
    import ast
    from types import SimpleNamespace

    for filename, variable in (("06_realtime_streaming.py", "WORKFLOW_RUN_ID"), ("07_runtime_validation.py", "workflow_id")):
        path = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse" / filename
        tree = ast.parse(path.read_text())
        seen = False
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == variable for target in node.targets):
                assignment = node
                seen = True
                continue
            if seen:
                after = node
                break
        # Exercise the actual input binding, before stream/checkpoint resources.
        scope = {**POLICY, "dbutils": SimpleNamespace(widgets=SimpleNamespace(get=lambda _: value))}
        block = [assignment]
        if filename.startswith("06") and isinstance(after, ast.If):
            block.append(after)
        with pytest.raises(ValueError, match="workflow run ID"):
            exec(compile(ast.Module(body=block, type_ignores=[]), str(path), "exec"), scope)


def test_stream_keeps_existing_standalone_execution_marker():
    bind = POLICY["stream_workflow_id"]
    assert bind("") == ""
    assert bind("42") == "42"


@pytest.mark.parametrize("recover,token", [("TRUE", "2026-12-12"), ("true", "2999-01-01"),
                                            ("true", "20261212"), ("true", "2026-02-30"),
                                            ("yes", "one-manual-batch")])
def test_stream_rejects_bad_recovery_mode_or_date_before_volume_io(recover, token):
    import ast
    import re
    import uuid
    from datetime import date, datetime, timezone
    from types import SimpleNamespace
    from unittest.mock import Mock

    path = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/06_realtime_streaming.py"
    tree = ast.parse(path.read_text())
    start = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Expr)
                 and isinstance(node.value, ast.Call) and any(isinstance(arg, ast.Constant)
                 and arg.value == "stream_workflow_run_id" for arg in node.value.args))
    stop = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.Try)
                and any(isinstance(arg, ast.Constant) and "CREATE VOLUME" in str(arg.value)
                        for arg in ast.walk(node)))
    widgets = SimpleNamespace(text=lambda *_: None, dropdown=lambda *_: None,
                              get={"stream_workflow_run_id": "42", "recover_missing_dates": recover,
                                   "event_batch_id": token}.__getitem__)
    spark = Mock()
    scope = {**POLICY, "dbutils": SimpleNamespace(widgets=widgets), "spark": spark, "CAT": "workspace",
             "FILE_VOLUME": "retail_ai_files", "date": date, "datetime": datetime, "timezone": timezone,
             "uuid": uuid, "re": re, "_stream_start": datetime(2026, 12, 13, tzinfo=timezone.utc)}
    with pytest.raises(ValueError, match="landing recovery"):
        exec(compile(ast.Module(body=tree.body[start:stop + 1], type_ignores=[]), str(path), "exec"), scope)
    spark.sql.assert_not_called()


@pytest.mark.parametrize("suffix", [" ", "\n", " " * 32 + "hidden"])
def test_generation_readers_cannot_normalize_an_invalid_marker(suffix):
    import ast
    import re
    from types import SimpleNamespace

    folder = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
    marker = "a" * 32
    fs = SimpleNamespace(head=lambda path, limit: (marker + suffix)[:limit])
    scope = dict(dbutils=SimpleNamespace(fs=fs), checkpoint="checkpoint", generation_file="marker", re=re)
    tree = ast.parse((folder / "06_realtime_streaming.py").read_text())
    i = next(i for i, n in enumerate(tree.body) if isinstance(n, ast.Assign)
             and getattr(n.targets[0], "id", "") == "CHECKPOINT_ID")
    with pytest.raises(RuntimeError, match="generation"):
        exec(compile(ast.Module(body=tree.body[i:i + 2], type_ignores=[]), "<stream>", "exec"), scope)

    validation = ast.parse((folder / "07_runtime_validation.py").read_text())
    assignment = next(n for n in ast.walk(validation) if isinstance(n, ast.Assign)
                      and getattr(n.targets[0], "id", "") == "generation")
    exec(compile(ast.Module(body=[assignment], type_ignores=[]), "<validation>", "exec"), scope)
    assert scope["generation"] != marker
