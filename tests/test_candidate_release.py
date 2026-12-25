"""Versioned fake storage tests protocol faults, not native Delta concurrency."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace
from uuid import UUID

import pytest

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0, str(ROOT))
import retail_candidate_materialization as candidate
import retail_candidate_release as release

CAT = "retail_demo_candidate_lifecycle"
APPROVAL = "approved-isolated-synthetic-fixture"


class Row(dict):
    def asDict(self):
        return dict(self)

    def __getattr__(self, name):
        return self[name]


class Frame:
    def __init__(self, spark, rows, schema):
        self.sparkSession = spark
        self.rows = list(rows)
        self.text = schema
        self.columns = [part.strip().split()[0] for part in schema.split(",")]
        self.schema = SimpleNamespace(jsonValue=lambda: {"type": "struct", "fields": [
            {"name": part.strip().split()[0], "type": part.strip().split()[1], "nullable": True, "metadata": {}}
            for part in schema.split(",")]}, simpleString=lambda: schema)

    def createTempView(self, name):
        assert name not in self.sparkSession.views
        self.sparkSession.views[name] = self

    def limit(self, n):
        return Frame(self.sparkSession, self.rows[:n], self.text)

    def collect(self):
        return [Row(zip(self.columns, values)) for values in self.rows]

    def count(self):
        return len(self.rows)

    def exceptAll(self, other):
        from collections import Counter
        return Frame(self.sparkSession, list((Counter(self.rows) - Counter(other.rows)).elements()), self.text)


class Store:
    def __init__(self):
        self.tables = {}
        self.views = {}
        self.writes = []
        self.queries = []
        self.next_id = 1
        self.hook = None
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.tables,
                                       dropTempView=lambda name: self.views.pop(name))

    def install(self, name, frame, version=0):
        self.tables[name] = {"id": str(UUID(int=self.next_id)), "format": "delta", "versions": {version: frame}}
        self.next_id += 1

    def append(self, name, frame):
        versions = self.tables[name]["versions"]
        versions[max(versions) + 1] = frame

    def table(self, name):
        versions = self.tables[name]["versions"]
        return versions[max(versions)]

    def createDataFrame(self, rows, schema):
        return Frame(self, rows, schema)

    @property
    def read(self):
        store = self
        class Reader:
            def option(self, key, value):
                assert key == "versionAsOf"
                self.version = value
                return self
            def table(self, name):
                return store.tables[name]["versions"][self.version]
        return Reader()

    def sql(self, statement, args=None):
        self.queries.append((statement, args))
        if self.hook:
            self.hook("before", statement, args)
        if statement.startswith("DESCRIBE DETAIL "):
            table = self.tables[statement.removeprefix("DESCRIBE DETAIL ")]
            return SimpleNamespace(first=lambda: Row(format=table["format"], id=table["id"]))
        if statement.startswith("DESCRIBE HISTORY "):
            table = self.tables[statement.removeprefix("DESCRIBE HISTORY ").removesuffix(" LIMIT 1")]
            return SimpleNamespace(first=lambda: Row(version=max(table["versions"])))
        if statement.startswith("CREATE SCHEMA IF NOT EXISTS "):
            assert statement == f"CREATE SCHEMA IF NOT EXISTS {CAT}.retail_v2_candidates"
        elif statement.startswith("CREATE TABLE "):
            match = re.fullmatch(r"CREATE TABLE ([A-Za-z0-9_.]+) USING DELTA AS SELECT \* FROM ([a-z0-9_]+)", statement)
            assert match
            name, view = match.groups()
            if name in self.tables:
                raise RuntimeError("already exists")
            source = self.views[view]
            self.install(name, Frame(self, deepcopy(source.rows), source.text))
            self.writes.append(name)
        elif statement.startswith("UPDATE "):
            name = statement.split()[1]
            actual = self.table(name)
            rows = []
            for kind, epoch, state in actual.rows:
                if kind == args["kind"] and epoch == args["epoch"] and state == args["old_state"]:
                    rows.append((kind, args["new_epoch"], args["new_state"]))
                else:
                    rows.append((kind, epoch, state))
            if rows != actual.rows:
                self.append(name, Frame(self, rows, actual.text))
                self.writes.append(name)
        else:
            raise AssertionError("Unexpected mutation or query: " + statement)
        if self.hook:
            self.hook("after", statement, args)
        return Frame(self, [], "result string")


def content(frame):
    return {"serialization": candidate.CONTENT_SERIALIZATION, "rows": len(frame.rows),
            "sha256": hashlib.sha256(json.dumps([frame.text, sorted(frame.rows)], separators=(",", ":")).encode()).hexdigest()}


@pytest.fixture(autouse=True)
def fake_content(monkeypatch):
    monkeypatch.setattr(candidate, "frame_content_evidence", content)


def prepared(store=None, version=7, amount="27.00"):
    store = store or Store()
    sources = {}
    for name, suffix in (("available_now", "retail_bronze.realtime_order_events"),
                         ("lakeflow", "retail_realtime.orders_bronze_stream")):
        table = "workspace." + suffix
        if table not in store.tables:
            store.install(table, Frame(store, [], "event_id string"), version)
        else:
            store.tables[table]["versions"][version] = Frame(store, [], "event_id string")
        sources[name] = release.table_pin(store, table)
    frames = {name: Frame(store, [(amount,)], "amount string") for name in ("order_state", "minute_metrics")}
    receipt = {"sources": sources,
               "module_sha256": {"retail_realtime_sales.py": hashlib.sha256((ROOT / "retail_realtime_sales.py").read_bytes()).hexdigest()},
               "candidate_outputs": {name: frame.schema.jsonValue() for name, frame in frames.items()},
               "candidate_content": candidate.output_content_evidence(frames), "persistent_mutations": False,
               "status": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL"}
    receipt["receipt_sha256"] = candidate._digest(receipt)
    result = candidate.materialize_candidate(store, frames, receipt, CAT, "stream", APPROVAL, True)
    return store, result["plan"]


def publish(store, plan, head=None):
    operation = release.plan_candidate_release(store, plan, APPROVAL, expected_head=head)
    return release.publish_candidate_release(store, operation, APPROVAL, True)


def test_publication_and_reader_are_version_pinned_after_raw_source_advance():
    store, plan = prepared()
    before = list(store.writes)
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    assert store.writes == before
    with pytest.raises(PermissionError):
        release.publish_candidate_release(store, operation)
    applied = release.publish_candidate_release(store, operation, APPROVAL, True)
    assert applied["status"] == "PUBLISHED" and applied["head"]["epoch"] == 1
    assert store.writes[-1].endswith("stream_release_head")
    assert not store.views
    for pin in plan["source_receipt"]["sources"].values():
        store.append(pin["table"], store.table(pin["table"]))
    resolved = release.resolve_candidate_release(store, CAT, "stream")
    assert resolved["release"]["release_id"] == applied["release"]["release_id"]
    assert all("VERSION AS OF 0" in release.relation_sql(binding) for binding in resolved["bindings"].values())
    with pytest.raises(RuntimeError, match="Source identity/head changed"):
        release.plan_candidate_release(store, plan, APPROVAL, applied["head"])


def test_refresh_publishes_next_complete_generation_and_preserves_previous_then_rolls_back():
    store, first = prepared()
    one = publish(store, first)
    store, second = prepared(store, version=8, amount="0.00")
    two = publish(store, second, one["head"])
    assert two["head"]["epoch"] == 2 and one["release"]["release_id"] != two["release"]["release_id"]
    operation = release.plan_candidate_rollback(store, CAT, "stream", one["head"])
    rollback = release.publish_candidate_release(store, operation, APPROVAL, True)
    assert rollback["status"] == "ROLLED_BACK" and rollback["head"]["epoch"] == 3
    assert release.resolve_candidate_release(store, CAT, "stream")["release"] == one["release"]
    assert rollback["head"]["frontier_sources"] == two["head"]["frontier_sources"]
    assert all(table in store.tables for table in first["tables"].values())
    with pytest.raises(RuntimeError, match="regression/replacement"):
        release._assert_frontier(first["source_receipt"]["sources"], rollback["head"])
    retried = release.publish_candidate_release(store, operation, APPROVAL, True)
    assert retried["recovered_acknowledgement"] and retried["head"] == rollback["head"]


def test_stale_writer_cannot_replace_newer_release():
    store, first = prepared()
    one = publish(store, first)
    store, second = prepared(store, version=8, amount="18.00")
    stale = release.plan_candidate_release(store, second, APPROVAL, one["head"])
    accepted = release.publish_candidate_release(store, stale, APPROVAL, True)
    different = deepcopy(stale)
    different["publisher_sha256"] = stale["publisher_sha256"]
    different["rollback_from"] = {"not": "a normal publish predecessor"}
    different["operation_id"] = release._digest({k: v for k, v in different.items() if k != "operation_id"})
    with pytest.raises(RuntimeError, match="Stale release writer"):
        release.publish_candidate_release(store, different, APPROVAL, True)
    assert release.read_release_head(store, CAT, "stream") == accepted["head"]


@pytest.mark.parametrize("point", ["after_head_create", "after_manifest", "before_update", "lost_ack"])
def test_interruption_and_lost_ack_retry_do_not_publish_partial_or_duplicate_generations(point):
    store, plan = prepared()
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    fired = False
    def fault(when, sql, args):
        nonlocal fired
        match = ((point == "after_head_create" and when == "after" and sql.startswith("CREATE TABLE ") and "_release_head " in sql)
                 or (point == "after_manifest" and when == "after" and sql.startswith("CREATE TABLE ") and "_release " in sql)
                 or (point == "before_update" and when == "before" and sql.startswith("UPDATE "))
                 or (point == "lost_ack" and when == "after" and sql.startswith("UPDATE ")))
        if match and not fired:
            fired = True
            raise RuntimeError("injected acknowledgement/interruption")
    store.hook = fault
    if point == "before_update":
        with pytest.raises(RuntimeError, match="injected"):
            release.publish_candidate_release(store, operation, APPROVAL, True)
        assert release.read_release_head(store, CAT, "stream")["epoch"] == 0
        with pytest.raises(RuntimeError, match="No complete"):
            release.resolve_candidate_release(store, CAT, "stream")
    else:
        assert release.publish_candidate_release(store, operation, APPROVAL, True)["status"] == "PUBLISHED"
    store.hook = None
    final = release.publish_candidate_release(store, operation, APPROVAL, True)
    assert final["head"]["epoch"] == 1 and not store.views
    head_writes = [table for table in store.writes if table.endswith("_release_head")]
    assert len(head_writes) == 2  # create plus exactly one update


def test_source_advance_and_post_preparation_corruption_block_publication():
    store, plan = prepared()
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    pin = next(iter(plan["source_receipt"]["sources"].values()))
    store.append(pin["table"], store.table(pin["table"]))
    with pytest.raises(RuntimeError, match="Source identity/head changed"):
        release.publish_candidate_release(store, operation, APPROVAL, True)
    assert release.read_release_head(store, CAT, "stream") is None
    store, plan = prepared()
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    table = plan["tables"]["minute_metrics"]
    store.tables[table]["versions"][0] = Frame(store, [("999.00",)], "amount string")
    with pytest.raises(RuntimeError, match="Persisted release content"):
        release.publish_candidate_release(store, operation, APPROVAL, True)
    assert release.read_release_head(store, CAT, "stream") is None


def test_duplicate_head_modified_output_or_manifest_fail_reader_and_rollback():
    store, plan = prepared()
    applied = publish(store, plan)
    output = plan["tables"]["minute_metrics"]
    store.append(output, Frame(store, [("999.00",)], "amount string"))
    with pytest.raises(RuntimeError, match="Immutable candidate output changed"):
        release.resolve_candidate_release(store, CAT, "stream")
    store, plan = prepared()
    applied = publish(store, plan)
    table = applied["head"]["table"]
    frame = store.table(table)
    store.append(table, Frame(store, frame.rows * 2, frame.text))
    with pytest.raises(RuntimeError, match="exactly one row"):
        release.read_release_head(store, CAT, "stream")


def test_rollback_rejects_forged_or_expired_historical_head_receipt():
    store, first = prepared()
    one = publish(store, first)
    store, second = prepared(store, version=8, amount="9.00")
    two = publish(store, second, one["head"])
    wrong = {**one["head"], "release_id": "a" * 64}
    with pytest.raises(RuntimeError, match="not an earlier publication"):
        release.plan_candidate_rollback(store, CAT, "stream", wrong)
    del store.tables[one["head"]["table"]]["versions"][one["head"]["version"]]
    with pytest.raises(KeyError):
        release.plan_candidate_rollback(store, CAT, "stream", one["head"])
    assert release.read_release_head(store, CAT, "stream") == two["head"]


@pytest.mark.parametrize("target", ["workspace", "retail_demo_dev", "careflow", "retail_demo_candidate_x;DROP", "retail_demo_candidate_"])
def test_release_namespace_rejects_active_or_unrelated_catalogs(target):
    with pytest.raises(ValueError, match="isolated"):
        release.release_locations(target, "stream")


def test_create_only_release_sql_has_no_replace_drop_append_or_checkpoint_change():
    store, plan = prepared()
    publish(store, plan)
    mutations = [sql for sql, _ in store.queries if not sql.startswith("DESCRIBE")]
    assert all(sql.startswith(("CREATE TABLE ", "CREATE SCHEMA IF NOT EXISTS ", "UPDATE ")) for sql in mutations)
    assert not any(word in " ".join(mutations) for word in ("DROP ", "REPLACE ", "OVERWRITE", "VACUUM", "checkpoint"))
    assert all(CAT in sql for sql in mutations)


def test_competing_conditional_update_cannot_reuse_the_observed_head(monkeypatch):
    store, first = prepared()
    one = publish(store, first)
    store, second = prepared(store, version=8, amount="10.00")
    operation = release.plan_candidate_release(store, second, APPROVAL, one["head"])
    once = False
    def competing(when, sql, args):
        nonlocal once
        if when == "before" and sql.startswith("UPDATE ") and not once:
            once = True
            table = one["head"]["table"]
            actual = store.table(table)
            state = json.loads(actual.rows[0][2])
            state["operation_id"] = "f" * 64
            store.append(table, Frame(store, [("stream", 2, release._json(state))], actual.text))
    store.hook = competing
    with pytest.raises(RuntimeError, match="lost its predecessor fence"):
        release.publish_candidate_release(store, operation, APPROVAL, True)
    head = release.read_release_head(store, CAT, "stream")
    assert head["operation_id"] == "f" * 64 and head["release_id"] == one["release"]["release_id"]


def test_archived_release_validation_does_not_require_current_transform_source(monkeypatch):
    store, plan = prepared()
    applied = publish(store, plan)
    monkeypatch.setattr(candidate, "_validate_receipt", lambda *_: (_ for _ in ()).throw(ValueError("new implementation")))
    # The archived digest/pin chain is sufficient for existing reader resolution;
    # newly publishing an old candidate under new code still fails closed.
    assert release.resolve_candidate_release(store, CAT, "stream")["release"] == applied["release"]
    with pytest.raises(ValueError, match="new implementation"):
        release.plan_candidate_release(store, plan, APPROVAL, applied["head"])


def test_public_head_parser_rejects_untyped_or_noncanonical_metadata_pins():
    row = {"candidate_kind": "stream", "epoch": 0, "state_json": release._json(release._initial_state())}
    pin = {"table": release.release_locations(CAT, "stream")["head_table"],
           "table_id": "00000000-0000-0000-0000-000000000001", "version": 0}
    for changed in ({"version": True}, {"version": -1}, {"table_id": "not-a-uuid"}, {"table": "workspace.x.y; DROP"}):
        with pytest.raises(ValueError):
            release.parse_release_head(row, {**pin, **changed})


def test_low_level_empty_window_policy_cannot_publish_the_initial_release():
    store, original = prepared()
    receipt = deepcopy(original["source_receipt"])
    receipt["refresh_window_policy"] = "FULL_HISTORY_REQUIRED_WINDOW_MAY_BE_EMPTY"
    receipt["receipt_sha256"] = candidate._digest({k: v for k, v in receipt.items() if k != "receipt_sha256"})
    frames = {name: store.table(table) for name, table in original["tables"].items()}
    plan = candidate.materialize_candidate(store, frames, receipt, CAT, "stream", APPROVAL, True)["plan"]
    before = list(store.writes)
    with pytest.raises(RuntimeError, match="already published stream release"):
        release.plan_candidate_release(store, plan, APPROVAL)
    assert release.read_release_head(store, CAT, "stream") is None and store.writes == before
    # The same strict policy is eligible after actual initial acceptance.
    accepted = publish(store, original)
    assert release.plan_candidate_release(store, plan, APPROVAL, accepted["head"])["action"] == "PUBLISH"


def test_table_pin_rejects_recreation_between_detail_and_history():
    store = Store()
    table = "workspace.retail_bronze.orders"
    frame = Frame(store, [], "key string")
    store.install(table, frame, 7)

    def replace(when, statement, _):
        if when == "before" and statement.startswith("DESCRIBE HISTORY"):
            store.install(table, frame)

    store.hook = replace
    with pytest.raises(RuntimeError, match="identity changed while pinning"):
        release.table_pin(store, table)


def test_release_metadata_rejects_replacement_at_the_versioned_read():
    store = Store()
    table = "workspace.retail_bronze.orders"
    frame = Frame(store, [("prior",)], "key string")
    store.install(table, frame)
    pin = release.table_pin(store, table)

    class ReplacingStore(Store):
        @property
        def read(self):
            store.install(table, Frame(store, [("replacement",)], "key string"))
            return store.read

    replacing = ReplacingStore()
    replacing.tables = store.tables
    with pytest.raises(RuntimeError, match="identity changed while reading metadata"):
        release._one(replacing, pin, ["key"])


def test_acknowledgement_recovery_requires_the_immutable_manifest():
    store, plan = prepared()
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    published = release.publish_candidate_release(store, operation, APPROVAL, True)
    manifest_table = published["head"]["release_table"]
    store.append(manifest_table, store.table(manifest_table))
    with pytest.raises(RuntimeError, match="manifest was modified"):
        release.publish_candidate_release(store, operation, APPROVAL, True)


def test_acknowledgement_recovery_rechecks_head_after_full_verification(monkeypatch):
    store, plan = prepared()
    operation = release.plan_candidate_release(store, plan, APPROVAL)
    published = release.publish_candidate_release(store, operation, APPROVAL, True)
    head_table = published["head"]["table"]
    original = release._verify_release

    def rotate(spark, manifest, full_content=False):
        result = original(spark, manifest, full_content)
        store.append(head_table, store.table(head_table))
        return result

    monkeypatch.setattr(release, "_verify_release", rotate)
    with pytest.raises(RuntimeError, match="head changed during acknowledgement"):
        release.publish_candidate_release(store, operation, APPROVAL, True)


def test_delta_read_version_cannot_overflow_bigint():
    with pytest.raises(ValueError, match="Delta version"):
        release._pin_valid({"table": "workspace.retail_bronze.orders",
                            "table_id": str(UUID(int=1)), "version": 2**63})


@pytest.mark.parametrize("fault", ["zero_identity", "epoch", "source_version", "rollback_regression"])
def test_invalid_head_cannot_supply_candidate_readers(fault):
    store, plan = prepared()
    head = publish(store, plan)["head"]
    table = head["table"]
    frame = store.table(table)
    kind, epoch, raw = frame.rows[0]
    state = json.loads(raw)
    if fault == "zero_identity":
        store.tables[table]["id"] = str(UUID(int=0))
    elif fault == "epoch":
        epoch += 5
    else:
        state["frontier_sources"]["available_now"]["version"] -= 1
        if fault == "rollback_regression":
            state["action"] = "ROLLBACK"
    frame.rows = [(kind, epoch, release._json(state))]
    with pytest.raises((ValueError, RuntimeError)):
        release.resolve_candidate_release(store, CAT, "stream")


def test_cross_catalog_manifest_copy_cannot_redirect_resolution():
    store, plan = prepared()
    head = publish(store, plan)["head"]
    other = "retail_demo_candidate_other"
    manifest_table = head["release_table"].replace(CAT, other)
    store.install(manifest_table, store.table(head["release_table"]))
    original = store.table(head["table"])
    kind, epoch, raw = original.rows[0]
    state = {**json.loads(raw), "release_table": manifest_table}
    table = release.release_locations(other, kind)["head_table"]
    store.install(table, Frame(store, [(kind, epoch, release._json(state))], original.text), epoch)
    with pytest.raises((ValueError, RuntimeError)):
        release.resolve_candidate_release(store, other, kind)
