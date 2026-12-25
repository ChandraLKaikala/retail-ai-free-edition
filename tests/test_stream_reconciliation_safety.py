"""Metadata-only fakes test source pins/guards; they are not native validation."""

from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"))
import retail_stream_reconciliation as reconcile
import retail_candidate_materialization as materialization

START = datetime(2020, 1, 1, tzinfo=timezone.utc)
END = datetime(2020, 1, 1, 0, 1, tzinfo=timezone.utc)
AS_OF = datetime(2020, 1, 1, 1, tzinfo=timezone.utc)
REVISION = "a" * 40


@pytest.fixture(autouse=True)
def metadata_only_content(monkeypatch):
    monkeypatch.setattr(materialization, "output_content_evidence", lambda frames: {
        name: {"rows": 1, "sha256": "0" * 64, "serialization": "metadata-test-fake"} for name in frames})


class NativeMetadataFake:
    version = "3.5.8-test-fake"
    conf = SimpleNamespace(get=lambda _: "UTC")

    def __init__(self):
        self.pins = {
            name: reconcile.source_pin("workspace", name, f"{number:08d}-1111-1111-1111-111111111111", number)
            for number, name in enumerate(reconcile.SOURCE_SUFFIXES, 1)
        }
        self.queries = []
        self.reads = []
        self.identity_changed = False
        self.head_changed = False

    def sql(self, query):
        self.queries.append(query)
        table = next(value for value in self.pins.values() if value["table"] in query)
        if query.startswith("DESCRIBE DETAIL "):
            row = SimpleNamespace(format="delta", id="replaced" if self.identity_changed else table["table_id"])
        elif query.startswith("DESCRIBE HISTORY "):
            row = SimpleNamespace(version=table["version"] + int(self.head_changed))
        else:
            raise AssertionError("No mutation query is permitted")
        return SimpleNamespace(first=lambda: row)

    @property
    def read(self):
        owner = self

        class Reader:
            def option(self, key, value):
                assert key == "versionAsOf"
                self.version = value
                return self

            def table(self, name):
                owner.reads.append((name, self.version))
                return SimpleNamespace(schema=SimpleNamespace(jsonValue=lambda: {"type": "fake-schema"}))

        return Reader()


def run(spark):
    return reconcile.run_stream_dry_run(spark, "workspace", spark.pins, START, END, AS_OF, REVISION)


def test_native_entry_point_reads_exact_versions_and_emits_no_mutation(monkeypatch):
    spark = NativeMetadataFake()
    monkeypatch.setattr(reconcile, "compare_candidate_histories", lambda left, right, *_: (
        {"order_state": left, "minute_metrics": right}, {"comparisons": {"fixture": True}}))
    _, receipt = run(spark)
    assert set(spark.reads) == {(value["table"], value["version"]) for value in spark.pins.values()}
    assert all(query.startswith("DESCRIBE ") for query in spark.queries)
    assert receipt["sources"] == spark.pins and receipt["persistent_mutations"] is False
    assert receipt["source_revision"] == REVISION and receipt["historical_precision_recovered"] is False
    assert len(receipt["module_sha256"]) == 4 and len(receipt["receipt_sha256"]) == 64


@pytest.mark.parametrize("change", ["identity_changed", "head_changed"])
def test_native_receipt_cannot_certify_mid_run_source_change(monkeypatch, change):
    spark = NativeMetadataFake()

    def compared(left, right, *_):
        setattr(spark, change, True)
        return {"order_state": left, "minute_metrics": right}, {}

    monkeypatch.setattr(reconcile, "compare_candidate_histories", compared)
    with pytest.raises(RuntimeError, match="identity differs|head advanced"):
        run(spark)
    assert all(query.startswith("DESCRIBE ") for query in spark.queries)


def test_unapproved_apply_and_unreviewed_source_table_fail_before_spark_access():
    spark = NativeMetadataFake()
    with pytest.raises(PermissionError):
        reconcile.prepare_stream_candidate(spark, "workspace", spark.pins, START, END, AS_OF, REVISION,
                                            "retail_demo_candidate_review", opt_in=True)
    spark.pins["available_now"]["table"] = "workspace.drugsafety360_bronze.provider"
    with pytest.raises(ValueError, match="outside the reviewed"):
        run(spark)
    assert not spark.queries and not spark.reads


def test_both_paths_must_be_distinct_delta_sources():
    spark = NativeMetadataFake()
    spark.pins["lakeflow"]["table_id"] = spark.pins["available_now"]["table_id"]
    with pytest.raises(ValueError, match="distinct source Delta identities"):
        run(spark)
    assert not spark.queries


def test_native_timezone_and_future_window_fail_before_source_access():
    spark = NativeMetadataFake()
    spark.conf = SimpleNamespace(get=lambda _: "America/Chicago")
    with pytest.raises(ValueError, match="UTC Spark session"):
        run(spark)
    assert not spark.queries


def test_default_preparation_only_returns_plan_and_changed_receipt_blocks_apply(monkeypatch):
    spark = NativeMetadataFake()
    monkeypatch.setattr(reconcile, "run_stream_dry_run", lambda *_: ({"frame": object()}, {"verified": True}))
    monkeypatch.setattr(materialization, "prepare_candidate_plan", lambda *_: {"plan_id": "review-only"})
    monkeypatch.setattr(materialization, "materialize_candidate", lambda *_args, **_kwargs: pytest.fail("unexpected write"))
    result = reconcile.prepare_stream_candidate(spark, "workspace", spark.pins, START, END, AS_OF, REVISION,
                                                 "retail_demo_candidate_review")
    assert result["persistent_mutations"] is False and result["plan"]["plan_id"] == "review-only"
    with pytest.raises(RuntimeError, match="evidence changed"):
        reconcile.prepare_stream_candidate(spark, "workspace", spark.pins, START, END, AS_OF, REVISION,
                                             "retail_demo_candidate_review", expected_receipt={"verified": False},
                                             approval_reference="operator-approved-plan", opt_in=True)
    assert not spark.queries


def test_invalid_refresh_window_policy_is_rejected_before_source_reads():
    spark = NativeMetadataFake()
    with pytest.raises(ValueError, match="explicit boolean"):
        reconcile.run_stream_dry_run(spark, "workspace", spark.pins, START, END, AS_OF, REVISION,
                                    allow_empty_window="true")
    assert not spark.queries and not spark.reads


@pytest.mark.parametrize("bad_version", [False, "2", 2.1, -1, 2**63, 0])
def test_invalid_observed_head_cannot_certify_source_history(monkeypatch, bad_version):
    spark = NativeMetadataFake()
    original = spark.sql
    spark.sql = lambda query: (SimpleNamespace(first=lambda: SimpleNamespace(version=bad_version))
                               if query.startswith("DESCRIBE HISTORY") else original(query))
    monkeypatch.setattr(reconcile, "compare_candidate_histories", lambda left, right, *_: (
        {"order_state": left, "minute_metrics": right}, {}))
    with pytest.raises(RuntimeError):
        run(spark)
    assert not spark.reads
