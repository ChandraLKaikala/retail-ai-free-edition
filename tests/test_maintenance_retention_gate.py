"""Exercise Retail maintenance as a read-only decision fixture."""
import ast
from pathlib import Path
import re
from types import SimpleNamespace

import pytest


SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/09_maintenance.py"
STREAM = "workspace.retail_gold.live_sales_minute"
CORE = "workspace.retail_ml.churn_predictions"
ORIGINAL = "01234567-89ab-cdef-0123-456789abcdef"
REPLACEMENT = "11234567-89ab-cdef-0123-456789abcdef"


def detail(**changes):
    return SimpleNamespace(**({"format": "delta", "id": ORIGINAL, "numFiles": 8,
                               "sizeInBytes": 1024} | changes))


def fixture(details=(), stream_checks=()):
    calls = []
    descriptions = iter(details)
    health = iter(stream_checks)

    def sql(query):
        calls.append(query)
        if query.startswith("DESCRIBE DETAIL"):
            item = next(descriptions)
            if isinstance(item, Exception):
                raise item
            return SimpleNamespace(first=lambda: item)
        return SimpleNamespace(collect=lambda: [])

    nodes = [node for node in ast.parse(SOURCE.read_text()).body
             if isinstance(node, ast.FunctionDef) and node.name != "streaming_recovery_eligible"]
    scope = {"spark": SimpleNamespace(sql=sql), "re": re,
             "streaming_recovery_eligible": lambda: next(health)}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), scope)
    return SimpleNamespace(**scope, calls=calls)


def test_default_does_not_delete_old_versions():
    test = fixture([detail()])
    assert test.maintain_table(CORE, detail(), "weekly", STREAM, True, False) == ["OPTIMIZE"]
    assert test.calls == [f"DESCRIBE DETAIL {CORE}", f"OPTIMIZE {CORE}"]


def test_explicit_retention_and_fresh_stream_recovery_both_required():
    test = fixture()
    assert test.maintain_table(STREAM, detail(), "weekly", STREAM, False, True) == []
    assert test.calls == []
    test = fixture([detail(), detail()], [True, True])
    assert test.maintain_table(STREAM, detail(), "weekly", STREAM, True, True) == ["OPTIMIZE", "VACUUM"]
    assert test.calls[-1] == f"VACUUM {STREAM} RETAIN 168 HOURS"
    test = fixture([detail()], [True, False])
    assert test.maintain_table(STREAM, detail(), "weekly", STREAM, True, True) == ["OPTIMIZE"]
    assert test.calls[-1] == f"OPTIMIZE {STREAM}"


def test_inspection_has_no_mutations_and_zero_files_does_not_divide():
    test = fixture()
    assert test.maintain_table(CORE, detail(), "inspect", STREAM, True, True) == []
    assert test.maintain_table(CORE, detail(numFiles=0, sizeInBytes=0), "weekly", STREAM, True, False) == []
    assert test.calls == []


def test_streaming_metadata_unavailability_does_not_block_other_tables():
    test = fixture([RuntimeError("Missing streaming table"), detail(), RuntimeError("Missing core table")])
    assert test.describe_maintenance_table(STREAM, "weekly", STREAM, False) is None
    assert not test.calls
    assert test.describe_maintenance_table(STREAM, "inspect", STREAM, False) is None
    assert test.describe_maintenance_table(CORE, "weekly", STREAM, False).format == "delta"
    with pytest.raises(RuntimeError, match="Missing core table"):
        test.describe_maintenance_table(CORE, "inspect", STREAM, False)


@pytest.mark.parametrize("change", [
    {"id": None}, {"id": "other"}, {"numFiles": True}, {"sizeInBytes": -5},
    {"numFiles": -1}, {"numFiles": 0}, {"sizeInBytes": 0},
])
def test_inconsistent_delta_details_fail_before_mutation(change):
    test = fixture([detail(), detail(**change)])
    with pytest.raises(RuntimeError):
        test.preflight_tables([CORE, "workspace.retail_bronze.orders"], "weekly", STREAM, True)
    assert all(query.startswith("DESCRIBE DETAIL") for query in test.calls)


def test_physical_replacement_before_vacuum_does_not_touch_replacement():
    test = fixture([detail(), detail(id=REPLACEMENT)])
    with pytest.raises(RuntimeError, match="Physical Delta table changed"):
        test.maintain_table(CORE, detail(), "weekly", STREAM, True, True)
    assert test.calls == [f"DESCRIBE DETAIL {CORE}", f"OPTIMIZE {CORE}", f"DESCRIBE DETAIL {CORE}"]


def test_nil_uuid_fails_before_mutation():
    test = fixture([detail(id="00000000-0000-0000-0000-000000000000")])
    with pytest.raises(RuntimeError, match="Invalid physical Delta identity"):
        test.preflight_tables([CORE], "weekly", STREAM, True)
    assert test.calls == [f"DESCRIBE DETAIL {CORE}"]


def test_case_variant_aliases_fail_before_mutation():
    test = fixture([detail(), detail(id=ORIGINAL.upper())])
    with pytest.raises(RuntimeError, match="same physical Delta table"):
        test.preflight_tables([CORE, "workspace.retail_bronze.orders"], "weekly", STREAM, True)
    assert all(query.startswith("DESCRIBE DETAIL") for query in test.calls)


@pytest.mark.parametrize("current", [
    detail(numFiles=0, sizeInBytes=0),
    detail(numFiles=7),
    detail(sizeInBytes=8 * 32 * 1024 * 1024 + 1),
])
def test_stale_compaction_decision_cannot_authorize_optimize(current):
    test = fixture([current])
    assert test.maintain_table(CORE, detail(), "weekly", STREAM, True, False) == []
    assert test.calls == [f"DESCRIBE DETAIL {CORE}"]


def test_fresh_compaction_boundary_and_uuid_case_change_use_one_recheck():
    test = fixture([detail(id=ORIGINAL.upper(), sizeInBytes=8 * 32 * 1024 * 1024)])
    assert test.maintain_table(CORE, detail(), "weekly", STREAM, True, False) == ["OPTIMIZE"]
    assert test.calls == [f"DESCRIBE DETAIL {CORE}", f"OPTIMIZE {CORE}"]


def test_skipped_compaction_does_not_replace_the_independent_retention_gate():
    compacted = detail(numFiles=1)
    test = fixture([compacted, compacted], [True, True])
    assert test.maintain_table(STREAM, detail(), "weekly", STREAM, True, True) == ["VACUUM"]
    assert test.calls == [f"DESCRIBE DETAIL {STREAM}"] * 2 + [f"VACUUM {STREAM} RETAIN 168 HOURS"]
    test = fixture([compacted], [True, False])
    assert test.maintain_table(STREAM, detail(), "weekly", STREAM, True, True) == []
    assert test.calls == [f"DESCRIBE DETAIL {STREAM}"]


@pytest.mark.parametrize("new_writer", [False, True])
def test_writer_start_during_landing_review_blocks_stream_maintenance(new_writer):
    from datetime import datetime, timezone
    import runpy

    writer_active = False
    commit = SimpleNamespace(name="7", modificationTime=int(datetime.now(timezone.utc).timestamp()*1000))

    def sql(query, args=None):
        nonlocal writer_active
        if "ingestion_manifest" in query:
            writer_active = new_writer
            return SimpleNamespace(collect=lambda: [])
        assert "stream_executions" in query or "streaming_metrics" in query
        count = int(writer_active and "stream_executions" in query)
        return SimpleNamespace(first=lambda: {"count": count})

    fs = SimpleNamespace(ls=lambda *_: [], head=lambda *_: "a"*32)
    scope = dict(spark=SimpleNamespace(sql=sql), CAT="workspace", dbutils=SimpleNamespace(fs=fs),
                 COMMITTED_ROWS_SQL=runpy.run_path(str(SOURCE.with_name("retail_stream_recovery.py")))["COMMITTED_ROWS_SQL"],
                 checkpoint_path="/checkpoints", datetime=datetime, timezone=timezone, re=re,
                 certified_checkpoint_end=lambda *_: commit, committed_source_offset=lambda *_: 7,
                 processed_landing_files=lambda *a, **kw: set(), landing_backlog=lambda *_: set())
    node = next(node for node in ast.parse(SOURCE.read_text()).body
                if isinstance(node, ast.FunctionDef) and node.name == "streaming_recovery_eligible")
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), scope)
    assert scope["streaming_recovery_eligible"]() is (not new_writer)


@pytest.mark.parametrize("requested_mode", ["", "INSPECT", "inspec", "inspect "])
def test_unrecognized_notebook_mode_fails_before_maintenance(requested_mode, monkeypatch):
    import runpy

    monkeypatch.syspath_prepend(str(SOURCE.parent))
    statements = []

    def run_sql(query):
        statements.append(query)
        if query == "SELECT current_catalog() AS catalog":
            return SimpleNamespace(first=lambda: {"catalog": "workspace"})
        return SimpleNamespace(first=detail, collect=lambda: [])

    scope = {
        "spark": SimpleNamespace(sql=run_sql, conf=SimpleNamespace(set=lambda *_: None)),
        "dbutils": SimpleNamespace(widgets=SimpleNamespace(
            text=lambda *_: None, dropdown=lambda *_: None,
            get={"catalog": "workspace", "maintenance_mode": requested_mode,
                 "report_row_counts": "false", "verified_consumer_retention": "false"}.__getitem__,
        )),
    }
    with pytest.raises(ValueError, match="Unknown Retail maintenance mode"):
        runpy.run_path(str(SOURCE), init_globals=scope)
    assert statements == ["SELECT current_catalog() AS catalog"]


@pytest.mark.parametrize("change", ["new_file", "changed_offset", "padded_generation", "rotated_generation", None])
def test_stream_maintenance_rechecks_landing_offset_and_exact_marker(change):
    from datetime import datetime, timezone
    import runpy

    commit = SimpleNamespace(name="7", modificationTime=int(datetime.now(timezone.utc).timestamp()*1000))
    finished = False

    def sql(query, args=None):
        nonlocal finished
        if "ingestion_manifest" in query:
            return SimpleNamespace(collect=lambda: [])
        if "stream_executions" in query:
            finished = True
        return SimpleNamespace(first=lambda: {"count": 0})

    def ls(path):
        if path.endswith("incoming_orders") and finished and change == "new_file":
            return [SimpleNamespace(name="orders_2026-12-25.json")]
        return []

    def head(path, limit):
        if path.endswith("_retail_generation"):
            marker = "a" * 32
            if change == "padded_generation":
                marker += " " * 32 + "trailing data"
            if change == "rotated_generation" and finished:
                marker = "b" * 32
            return marker[:limit]
        assert path.endswith("/offsets/7")
        return "8" if change == "changed_offset" and finished else "7"

    scope = dict(spark=SimpleNamespace(sql=sql), CAT="workspace", checkpoint_path="/checkpoints",
                 dbutils=SimpleNamespace(fs=SimpleNamespace(ls=ls, head=head)),
                 COMMITTED_ROWS_SQL=runpy.run_path(str(SOURCE.with_name("retail_stream_recovery.py")))["COMMITTED_ROWS_SQL"],
                 datetime=datetime, timezone=timezone, re=re, certified_checkpoint_end=lambda *_: commit,
                 committed_source_offset=int, processed_landing_files=lambda *a, **kw: set(),
                 landing_backlog=lambda landed, processed: landed - processed)
    node = next(n for n in ast.parse(SOURCE.read_text()).body if getattr(n, "name", "") == "streaming_recovery_eligible")
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), scope)
    assert scope["streaming_recovery_eligible"]() is (change is None)
