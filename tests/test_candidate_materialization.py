"""Offline fake-storage fault injection, not native Delta transaction evidence."""

from collections import Counter
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0, str(ROOT))
import retail_candidate_materialization as candidate


class Schema:
    def __init__(self, text):
        self.text = text

    def jsonValue(self):
        return {"type": "struct", "fields": self.text}

    def simpleString(self):
        return self.text


class Frame:
    def __init__(self, spark, rows, schema="amount decimal(22,2)"):
        self.spark = spark
        self.rows = list(rows)
        self.schema = Schema(schema)
        self.format = "delta"

    def exceptAll(self, other):
        return Frame(self.spark, list((Counter(self.rows) - Counter(other.rows)).elements()), self.schema.text)

    def count(self):
        return len(self.rows)

    def limit(self, number):
        return Frame(self.spark, self.rows[:number], self.schema.text)

    @property
    def sparkSession(self):
        return self.spark

    def createTempView(self, name):
        assert name not in self.spark.views
        self.spark.views[name] = self


class Spark:
    def __init__(self):
        self.tables = {}
        self.writes = []
        self.queries = []
        self.views = {}
        self.source_id = "11111111-1111-1111-1111-111111111111"
        self.version = 7
        self.catalog = SimpleNamespace(tableExists=lambda table: table in self.tables,
                                       dropTempView=lambda name: self.views.pop(name))

    def table(self, name):
        return self.tables[name]

    def createDataFrame(self, rows, schema):
        return Frame(self, rows, schema)

    def sql(self, text):
        self.queries.append(text)
        if text.startswith("DESCRIBE DETAIL "):
            table = text.removeprefix("DESCRIBE DETAIL ")
            row = SimpleNamespace(format=self.tables[table].format if table in self.tables else "delta", id=self.source_id)
        elif text.startswith("DESCRIBE HISTORY "):
            row = SimpleNamespace(version=self.version)
        elif text == "CREATE SCHEMA IF NOT EXISTS retail_demo_candidate_review.retail_v2_candidates":
            row = None
        elif text.startswith("CREATE TABLE "):
            import re
            matched = re.fullmatch(r"CREATE TABLE ([A-Za-z0-9_.]+) USING DELTA AS SELECT \* FROM (retail_candidate_ctas_[0-9a-f]{32})", text)
            assert matched
            table, view = matched.groups()
            assert table not in self.tables
            frame = self.views[view]
            self.tables[table] = Frame(self, list(frame.rows), frame.schema.text)
            self.writes.append(table)
            row = None
        else:
            raise AssertionError("Unreviewed SQL statement: " + text)
        return SimpleNamespace(first=lambda: row, limit=lambda _: SimpleNamespace(collect=lambda: []))


@pytest.fixture(autouse=True)
def fake_storage_content_oracle(monkeypatch):
    """Fault tests bind contents too; actual Spark serialization has its own test."""
    def content(frame):
        rows = sorted([json.dumps(row, separators=(",", ":")) for row in frame.rows])
        digest = hashlib.sha256(json.dumps([frame.schema.text, rows], separators=(",", ":")).encode()).hexdigest()
        return {"serialization": "offline-fake-row-content-v1", "rows": len(rows), "sha256": digest}
    monkeypatch.setattr(candidate, "frame_content_evidence", content)


def inputs():
    spark = Spark()
    frames = {"order_state": Frame(spark, [("27.00",)]), "minute_metrics": Frame(spark, [("27.00",)])}
    receipt = {
        "sources": {"available_now": {"table": "workspace.retail_bronze.realtime_order_events",
                                      "table_id": spark.source_id, "version": 7}},
        "module_sha256": {"retail_realtime_sales.py": hashlib.sha256((ROOT / "retail_realtime_sales.py").read_bytes()).hexdigest()},
        "candidate_outputs": {name: frame.schema.jsonValue() for name, frame in frames.items()},
        "candidate_content": candidate.output_content_evidence(frames),
        "persistent_mutations": False,
        "status": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL",
    }
    receipt["receipt_sha256"] = candidate._digest(receipt)
    return spark, frames, receipt


def apply(spark, frames, receipt, **kwargs):
    return candidate.materialize_candidate(spark, frames, receipt, "retail_demo_candidate_review", "stream",
                                           approval_reference="operator-approval-2026-12-14", opt_in=True, **kwargs)


def verify(spark, frames, receipt):
    return candidate.verify_materialized_candidate(spark, frames, receipt, "retail_demo_candidate_review", "stream",
                                                   "operator-approval-2026-12-14")


def test_read_only_plan_has_no_ddl_or_writes_and_rejects_active_or_cross_project_targets():
    spark, frames, receipt = inputs()
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    assert not spark.queries and not spark.writes
    assert plan["checkpoint_changes"] is False and plan["active_reader_changes"] is False
    assert all(plan["plan_id"] in table for table in plan["tables"].values())
    for target in ("workspace", "retail_demo_dev", "careflow360", "retail_demo_candidate_x;DROP", "retail_demo_candidate_"):
        with pytest.raises(ValueError, match="separately authorized"):
            candidate.prepare_candidate_plan(frames, receipt, target, "stream")
    with pytest.raises(PermissionError):
        candidate.materialize_candidate(spark, frames, receipt, "retail_demo_candidate_review", "stream")
    assert not spark.queries and not spark.writes


@pytest.mark.parametrize("mutate", [
    lambda receipt: receipt["sources"]["available_now"].update(table="workspace.careflow_bronze.events"),
    lambda receipt: receipt["sources"]["available_now"].update(version=True),
    lambda receipt: receipt["module_sha256"].update({"../secret.py": "0" * 64}),
    lambda receipt: receipt.update(status="FAILED"),
    lambda receipt: receipt.update(candidate_outputs={}),
])
def test_freshly_rehashed_invalid_receipts_cannot_bypass_guards(mutate):
    spark, frames, receipt = inputs()
    mutate(receipt)
    receipt["receipt_sha256"] = candidate._digest({key: value for key, value in receipt.items() if key != "receipt_sha256"})
    with pytest.raises(ValueError):
        apply(spark, frames, receipt)
    assert not spark.writes


def test_changed_receipt_or_module_source_is_rejected_before_writes():
    spark, frames, receipt = inputs()
    receipt["sources"]["available_now"]["version"] = 8
    with pytest.raises(ValueError, match="receipt digest"):
        apply(spark, frames, receipt)
    receipt["receipt_sha256"] = candidate._digest({key: value for key, value in receipt.items() if key != "receipt_sha256"})
    receipt["module_sha256"]["retail_realtime_sales.py"] = "0" * 64
    receipt["receipt_sha256"] = candidate._digest({key: value for key, value in receipt.items() if key != "receipt_sha256"})
    with pytest.raises(ValueError, match="module source"):
        apply(spark, frames, receipt)
    assert not spark.writes


def test_partial_failure_has_no_complete_marker_and_retry_verifies_existing_output(monkeypatch):
    spark, frames, receipt = inputs()
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    save = candidate._save_new

    def interrupted(frame, table):
        if table == plan["tables"]["order_state"]:
            raise RuntimeError("synthetic interrupted write")
        save(frame, table)

    monkeypatch.setattr(candidate, "_save_new", interrupted)
    with pytest.raises(RuntimeError, match="synthetic interrupted"):
        apply(spark, frames, receipt)
    assert plan["prepared_table"] in spark.tables
    assert plan["tables"]["minute_metrics"] in spark.tables
    assert plan["complete_table"] not in spark.tables
    with pytest.raises(RuntimeError, match="Incomplete candidate"):
        verify(spark, frames, receipt)
    monkeypatch.setattr(candidate, "_save_new", save)
    applied = apply(spark, frames, receipt)
    assert applied["reader_cutover_performed"] is False
    assert spark.writes[-1] == plan["complete_table"]
    assert len(spark.writes) == 4  # prepared, two outputs, complete; none overwritten
    assert verify(spark, frames, receipt)["status"] == "VERIFIED_REQUIRES_CONSUMER_CUTOVER_APPROVAL"
    apply(spark, frames, receipt)
    assert len(spark.writes) == 4


def test_lost_acknowledgement_reuses_only_identical_committed_content(monkeypatch):
    spark, frames, receipt = inputs()
    save = candidate._save_new

    def lost_ack(frame, table):
        save(frame, table)
        raise RuntimeError("synthetic lost acknowledgement")

    monkeypatch.setattr(candidate, "_save_new", lost_ack)
    assert apply(spark, frames, receipt)["status"] == "ISOLATED_CANDIDATE_COMPLETE"
    assert len(spark.writes) == 4


def test_unowned_collision_corrupt_outputs_and_duplicate_receipts_fail_closed():
    spark, frames, receipt = inputs()
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    spark.tables[plan["tables"]["minute_metrics"]] = Frame(spark, [("wrong",)])
    with pytest.raises(RuntimeError, match="Unowned candidate"):
        apply(spark, frames, receipt)
    assert not spark.writes
    spark, frames, receipt = inputs()
    apply(spark, frames, receipt)
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    spark.tables[plan["tables"]["minute_metrics"]] = Frame(spark, [("wrong",)])
    with pytest.raises(RuntimeError, match="contents differ"):
        verify(spark, frames, receipt)
    with pytest.raises(RuntimeError, match="contents differ"):
        apply(spark, frames, receipt)
    assert len(spark.writes) == 4
    spark.tables[plan["tables"]["minute_metrics"]] = frames["minute_metrics"]
    marker = spark.tables[plan["complete_table"]]
    marker.rows *= 2
    with pytest.raises(RuntimeError, match="contents differ"):
        verify(spark, frames, receipt)


@pytest.mark.parametrize("replacement", ["version", "identity"])
def test_source_change_before_or_during_preparation_prevents_complete_receipt(monkeypatch, replacement):
    spark, frames, receipt = inputs()
    save = candidate._save_new
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")

    def advance(frame, table):
        save(frame, table)
        if table == plan["tables"]["order_state"]:
            if replacement == "version":
                spark.version += 1
            else:
                spark.source_id = "22222222-2222-2222-2222-222222222222"

    monkeypatch.setattr(candidate, "_save_new", advance)
    with pytest.raises(RuntimeError, match="Source identity/head changed"):
        apply(spark, frames, receipt)
    assert plan["complete_table"] not in spark.tables
    previous_writes = list(spark.writes)
    with pytest.raises(RuntimeError, match="Source identity/head changed"):
        apply(spark, frames, receipt)
    assert spark.writes == previous_writes


def test_same_schema_substituted_payload_cannot_reuse_approved_receipt():
    spark, frames, receipt = inputs()
    approved = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    frames["minute_metrics"] = Frame(spark, [("999.00",)])
    with pytest.raises(ValueError, match="output content differs"):
        apply(spark, frames, receipt)
    with pytest.raises(ValueError, match="output content differs"):
        verify(spark, frames, receipt)
    assert not spark.writes and approved["complete_table"] not in spark.tables


def test_existing_non_delta_relation_is_not_accepted_as_a_candidate():
    spark, frames, receipt = inputs()
    result = apply(spark, frames, receipt)
    table = result["plan"]["tables"]["minute_metrics"]
    spark.tables[table].format = "parquet"
    with pytest.raises(RuntimeError, match="native Delta tables"):
        verify(spark, frames, receipt)
    with pytest.raises(RuntimeError, match="native Delta tables"):
        apply(spark, frames, receipt)
    assert len(spark.writes) == 4


def test_late_or_nondeterministic_input_change_is_compared_to_approved_content(monkeypatch):
    spark, frames, receipt = inputs()
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    save = candidate._save_new

    def changed_after_preparation(frame, table):
        save(frame, table)
        if table == plan["prepared_table"]:
            frames["minute_metrics"].rows = [("999.00",)]

    monkeypatch.setattr(candidate, "_save_new", changed_after_preparation)
    with pytest.raises(RuntimeError, match="approved output content"):
        apply(spark, frames, receipt)
    assert plan["complete_table"] not in spark.tables
    assert spark.tables[plan["tables"]["minute_metrics"]].rows == [("999.00",)]


def test_create_only_sql_keeps_owned_view_until_action_and_cleans_it(monkeypatch):
    spark, frames, receipt = inputs()
    spark.views["unrelated_operator_view"] = object()
    apply(spark, frames, receipt)
    assert set(spark.views) == {"unrelated_operator_view"}
    assert all("IF NOT EXISTS" not in query and "REPLACE" not in query
               for query in spark.queries if query.startswith("CREATE TABLE "))
    plan = candidate.prepare_candidate_plan(frames, receipt, "retail_demo_candidate_review", "stream")
    saved_sql = spark.sql

    def denied(query):
        if query.startswith("CREATE TABLE "):
            raise PermissionError("synthetic denied create")
        return saved_sql(query)

    monkeypatch.setattr(spark, "sql", denied)
    with pytest.raises(PermissionError, match="denied create"):
        candidate._save_new(frames["order_state"], plan["tables"]["order_state"])
    assert set(spark.views) == {"unrelated_operator_view"}


def test_create_only_sql_rejects_unowned_target_before_registering_view():
    spark, frames, _ = inputs()
    with pytest.raises(ValueError, match="Unsafe isolated"):
        candidate._save_new(frames["order_state"], "workspace.retail_gold.live_sales_minute")
    assert not spark.views and not spark.queries and not spark.writes


def test_candidate_source_replacement_while_reading_history_prevents_any_write(monkeypatch):
    spark, frames, receipt = inputs()
    sql = spark.sql

    def replace_after_detail_read(statement):
        result = sql(statement)
        if statement.startswith("DESCRIBE HISTORY "):
            spark.source_id = "22222222-2222-2222-2222-222222222222"
        return result

    monkeypatch.setattr(spark, "sql", replace_after_detail_read)
    with pytest.raises(RuntimeError, match="identit"):
        apply(spark, frames, receipt)
    assert not spark.writes


@pytest.mark.parametrize("malformed", [True, "7", 7.1, 2**63])
def test_candidate_source_metadata_does_not_coerce_versions(monkeypatch, malformed):
    spark, frames, receipt = inputs()
    sql = spark.sql

    def return_malformed_history(statement):
        if statement.startswith("DESCRIBE HISTORY "):
            return SimpleNamespace(first=lambda: SimpleNamespace(version=malformed))
        return sql(statement)

    monkeypatch.setattr(spark, "sql", return_malformed_history)
    with pytest.raises((ValueError, RuntimeError), match="ersion"):
        apply(spark, frames, receipt)
    assert not spark.writes


@pytest.mark.parametrize("pin", [
    {"version": 2**63},
    {"table_id": "00000000-0000-0000-0000-000000000000"},
])
def test_candidate_plan_rejects_inoperable_pin_without_spark_access(pin):
    spark, frames, receipt = inputs()
    receipt["sources"]["available_now"].update(pin)
    fields = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
    receipt["receipt_sha256"] = candidate._digest(fields)
    with pytest.raises(ValueError, match="version|identity"):
        apply(spark, frames, receipt)
    assert not spark.queries
