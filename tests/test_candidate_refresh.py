"""Repeatable refresh orchestration with existing fake versioned Delta storage."""

from copy import deepcopy
from datetime import date, datetime, timezone
import hashlib
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"))
import retail_candidate_materialization as candidate
import retail_candidate_release as release
import retail_candidate_refresh as refresh
import retail_money_migration as money
import retail_stream_reconciliation as stream

from test_candidate_release import Store, Frame, CAT, APPROVAL, prepared, content

START = datetime(2020, 1, 1, tzinfo=timezone.utc)
END = datetime(2020, 1, 1, 0, 1, tzinfo=timezone.utc)
ASOF = datetime(2020, 1, 1, 1, tzinfo=timezone.utc)
REVISION = "a" * 40


@pytest.fixture(autouse=True)
def fake_content(monkeypatch):
    monkeypatch.setattr(candidate, "frame_content_evidence", content)


def planned_stream(monkeypatch, store=None, version=7, amount="27.00", previous=False):
    store, plan = prepared(store, version, amount)
    store.conf = SimpleNamespace(get=lambda _: "UTC")
    receipt = deepcopy(plan["source_receipt"])
    receipt["source_revision"] = REVISION
    receipt["module_sha256"]["retail_monetary_contract.py"] = hashlib.sha256(
        Path(money.__file__).with_name("retail_monetary_contract.py").read_bytes()).hexdigest()
    receipt["candidate_content"] = deepcopy(plan["source_receipt"]["candidate_content"])
    if previous:
        receipt["refresh_window_policy"] = "FULL_HISTORY_REQUIRED_WINDOW_MAY_BE_EMPTY"
    receipt["receipt_sha256"] = candidate._digest({k: v for k, v in receipt.items() if k != "receipt_sha256"})
    frames = {name: Frame(store, [(amount,)], "amount string") for name in ("order_state", "minute_metrics")}
    calls = []
    def dry_run(spark, catalog, pins, start, end, as_of, revision, *, allow_empty_window=False):
        assert (spark, catalog, start, end, as_of, revision) == (store, "workspace", START, END, ASOF, REVISION)
        assert pins == receipt["sources"] and allow_empty_window is previous
        calls.append("reconciled")
        return frames, receipt
    monkeypatch.setattr(stream, "run_stream_dry_run", dry_run)
    review = refresh.plan_stream_refresh(store, "workspace", CAT, START, END, ASOF, REVISION)
    return store, review, calls


def test_default_refresh_planning_and_apply_are_read_only_until_explicit_approval(monkeypatch):
    store, review, calls = planned_stream(monkeypatch)
    before = list(store.writes)
    assert review["status"] == "READY_FOR_APPROVED_REFRESH" and review["source_interval"]["previous"] == {}
    assert refresh.apply_candidate_refresh(store, review)["persistent_mutations"] is False
    assert store.writes == before and calls == ["reconciled"]
    with pytest.raises(PermissionError):
        refresh.apply_candidate_refresh(store, review, opt_in=True)
    assert store.writes == before
    applied = refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert calls == ["reconciled", "reconciled"] and applied["head"]["epoch"] == 1


def test_two_source_intervals_refresh_then_no_change_and_retry_create_no_extra_epoch(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    one = refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    store, second, _ = planned_stream(monkeypatch, store, 8, "0.00", previous=True)
    assert second["source_interval"]["previous"] == review["receipt"]["sources"]
    two = refresh.apply_candidate_refresh(store, second, APPROVAL, True)
    assert two["head"]["epoch"] == 2
    before = list(store.writes)
    assert refresh.apply_candidate_refresh(store, second, APPROVAL, True)["recovered_acknowledgement"] is True
    no_change = refresh.plan_stream_refresh(store, "workspace", CAT, START, END, ASOF, REVISION)
    assert no_change["status"] == "NO_SOURCE_OR_CONTRACT_CHANGE"
    assert refresh.apply_candidate_refresh(store, no_change, APPROVAL, True)["persistent_mutations"] is False
    assert store.writes == before and one["release"]["release_id"] != two["release"]["release_id"]

    # A previous implementation remains readable as history, but unchanged
    # input Delta versions do not permit skipping its full-history rebuild.
    old_release = deepcopy(two["release"])
    old_receipt = old_release["plan"]["source_receipt"]
    old_receipt["module_sha256"]["retail_monetary_contract.py"] = "0" * 64
    old_receipt["receipt_sha256"] = candidate._digest(
        {k: v for k, v in old_receipt.items() if k != "receipt_sha256"})
    monkeypatch.setattr(refresh, "_current", lambda *_: (two["head"], old_release))
    rebuilt = refresh.plan_stream_refresh(store, "workspace", CAT, START, END, ASOF, REVISION)
    assert rebuilt["status"] == "READY_FOR_APPROVED_REFRESH"
    assert rebuilt["receipt"] == second["receipt"] and store.writes == before


def test_stream_refresh_partial_candidate_and_publication_fault_resume_same_plan(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    candidate_target = review["candidate_plan"]["tables"]["order_state"]
    once = False
    def fault(when, sql, args):
        nonlocal once
        if when == "before" and candidate_target in sql and sql.startswith("CREATE TABLE ") and not once:
            once = True
            raise RuntimeError("interrupted candidate output")
    store.hook = fault
    with pytest.raises(RuntimeError, match="interrupted candidate"):
        refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert release.read_release_head(store, CAT, "stream") is None
    assert review["candidate_plan"]["complete_table"] not in store.tables
    store.hook = None
    applied = refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert applied["head"]["epoch"] == 1


def test_source_or_head_changes_reject_review_and_preserve_selected_generation(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    one = refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    store, second, _ = planned_stream(monkeypatch, store, 8, "9.00", previous=True)
    altered = deepcopy(second)
    altered["receipt"]["candidate_content"]["minute_metrics"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="review or implementation"):
        refresh.apply_candidate_refresh(store, altered, APPROVAL, True)
    pin = next(iter(second["receipt"]["sources"].values()))
    store.append(pin["table"], store.table(pin["table"]))
    with pytest.raises(RuntimeError, match="Source identity/head changed"):
        refresh.apply_candidate_refresh(store, second, APPROVAL, True)
    assert release.read_release_head(store, CAT, "stream") == one["head"]


def test_money_refresh_reuses_existing_dry_run_preparation_and_publish_contract(monkeypatch):
    store = Store()
    store.conf = SimpleNamespace(get=lambda _: "UTC")
    source = "workspace.retail_bronze.orders"
    store.install(source, Frame(store, [], "order_id string"), 4)
    sources = {"bronze_orders": release.table_pin(store, source)}
    names = {*money.OUTPUT_KEYS, *("bronze_" + name for name in money.MONEY_INPUTS)}
    frames = {name: Frame(store, [("10.01",)], "amount string") for name in names}
    receipt = {"sources": sources, "module_sha256": {
                   name: hashlib.sha256(Path(money.__file__).with_name(name).read_bytes()).hexdigest()
                   for name in ("retail_money_migration.py", "retail_monetary_contract.py")},
               "as_of_date": "2020-01-01", "candidate_outputs": {n: f.schema.jsonValue() for n, f in frames.items()},
               "candidate_content": candidate.output_content_evidence(frames), "persistent_mutations": False,
               "status": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL"}
    receipt["receipt_sha256"] = candidate._digest(receipt)
    events = []
    def dry_run(spark, catalog, as_of):
        assert spark is store and catalog == "workspace" and as_of == date(2020, 1, 1)
        events.append("read-only-money-reconciliation")
        return receipt
    def prepare(spark, actual, catalog, *, approval_reference=None, opt_in=False):
        assert actual == receipt
        events.append("apply" if opt_in else "plan")
        return (candidate.materialize_candidate(spark, frames, actual, catalog, "money", approval_reference, True)
                if opt_in else candidate.prepare_candidate_plan(frames, actual, catalog, "money"))
    monkeypatch.setattr(money, "run_money_dry_run", dry_run)
    monkeypatch.setattr(money, "prepare_money_candidate", prepare)
    review = refresh.plan_money_refresh(store, "workspace", CAT, date(2020, 1, 1))
    assert not store.writes and events == ["read-only-money-reconciliation", "plan"]
    result = refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert result["head"]["epoch"] == 1 and len(result["release"]["outputs"]) == 18
    no_change = refresh.plan_money_refresh(store, "workspace", CAT, date(2020, 1, 1))
    assert no_change["status"] == "NO_SOURCE_OR_CONTRACT_CHANGE" and events[-1] == "apply"
    assert refresh.apply_candidate_refresh(store, no_change, APPROVAL, True)["persistent_mutations"] is False

    old_release = deepcopy(result["release"])
    old_receipt = old_release["plan"]["source_receipt"]
    old_receipt["module_sha256"]["retail_monetary_contract.py"] = "0" * 64
    old_receipt["receipt_sha256"] = candidate._digest(
        {k: v for k, v in old_receipt.items() if k != "receipt_sha256"})
    monkeypatch.setattr(refresh, "_current", lambda *_: (result["head"], old_release))
    before = list(store.writes)
    rebuilt = refresh.plan_money_refresh(store, "workspace", CAT, date(2020, 1, 1))
    assert rebuilt["status"] == "READY_FOR_APPROVED_REFRESH"
    assert rebuilt["receipt"] == receipt and events[-2:] == ["read-only-money-reconciliation", "plan"]
    assert store.writes == before


def test_refresh_requires_boolean_opt_in_and_unchanged_source_code(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    with pytest.raises(ValueError, match="explicit boolean"):
        refresh.apply_candidate_refresh(store, review, APPROVAL, "true")
    review["refresher_sha256"] = "0" * 64
    review["refresh_id"] = refresh._digest({k: v for k, v in review.items() if k != "refresh_id"})
    with pytest.raises(ValueError, match="implementation changed"):
        refresh.apply_candidate_refresh(store, review, APPROVAL, True)


def test_optional_notebook_defaults_to_read_only_review_and_is_not_a_workflow_task(monkeypatch, capsys):
    """Execute the real notebook dispatcher with generated widget/service values."""
    called = []
    settings = {"as_of_date": "2020-01-01"}
    class Widgets:
        def text(self, name, default):
            settings.setdefault(name, default)
        def dropdown(self, name, default, values):
            settings.setdefault(name, default)
        def get(self, name):
            return settings[name]
    monkeypatch.setattr(refresh, "plan_money_refresh", lambda *args: called.append(args) or {"persistent_mutations": False})
    monkeypatch.setattr(refresh, "apply_candidate_refresh", lambda *_a, **_k: pytest.fail("default runner must not apply"))
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda key, value: None))
    path = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/CANDIDATE_RELEASE_RUNNER.py"
    exec(compile(path.read_text(), str(path), "exec"), {"spark": spark, "dbutils": SimpleNamespace(widgets=Widgets())})
    assert len(called) == 1 and called[0][-1] == date(2020, 1, 1)
    assert settings["execute_approved_native_operation"] == "false"
    assert json_from_output(capsys.readouterr().out)["persistent_mutations"] is False
    repo = path.parents[1]
    bundle_text = (repo / "databricks.yml").read_text() + "".join(p.read_text() for p in (repo / "resources").glob("*.yml"))
    assert "CANDIDATE_RELEASE_RUNNER" not in bundle_text


def json_from_output(value):
    import json
    return json.loads(value)


@pytest.mark.parametrize("rotation", ["head", "source"])
def test_no_change_apply_rejects_rotation_during_resolution(monkeypatch, rotation):
    store, review, _ = planned_stream(monkeypatch)
    refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    no_change = refresh.plan_stream_refresh(store, "workspace", CAT, START, END, ASOF, REVISION)
    assert no_change["status"] == "NO_SOURCE_OR_CONTRACT_CHANGE"
    table = (no_change["expected_head"]["table"] if rotation == "head"
             else next(iter(no_change["receipt"]["sources"].values()))["table"])
    original = release.resolve_candidate_release

    def rotate(*args):
        result = original(*args)
        store.append(table, store.table(table))
        return result

    monkeypatch.setattr(release, "resolve_candidate_release", rotate)
    with pytest.raises(RuntimeError, match="No-change receipt is stale"):
        refresh.apply_candidate_refresh(store, no_change, APPROVAL, True)


@pytest.mark.parametrize("fault", ["plan", "interval", "catalog"])
def test_inconsistent_rehashed_refresh_is_stopped_before_persistent_work(monkeypatch, fault):
    store, review, _ = planned_stream(monkeypatch)
    before = list(store.writes)
    if fault == "plan":
        review["candidate_plan"] = {**review["candidate_plan"], "plan_id": "a" * 64}
    elif fault == "interval":
        review["source_interval"]["current"] = {}
    else:
        review["request"]["source_catalog"] = "other"
    review["refresh_id"] = refresh._digest({k: v for k, v in review.items() if k != "refresh_id"})
    with pytest.raises(ValueError):
        refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert before == store.writes


def test_no_change_must_reference_the_current_release_receipt(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    no_change = refresh.plan_stream_refresh(store, "workspace", CAT, START, END, ASOF, REVISION)
    receipt = no_change["receipt"]
    receipt["comparisons"] = {"unrelated": True}
    receipt["receipt_sha256"] = candidate._digest({k: v for k, v in receipt.items() if k != "receipt_sha256"})
    no_change["refresh_id"] = refresh._digest({k: v for k, v in no_change.items() if k != "refresh_id"})
    with pytest.raises(RuntimeError, match="stale"):
        refresh.apply_candidate_refresh(store, no_change, APPROVAL, True)


def test_source_catalog_isolation_is_case_insensitive(monkeypatch):
    store, review, _ = planned_stream(monkeypatch)
    receipt = review["receipt"]
    pin = receipt["sources"]["lakeflow"]
    pin["table"] = pin["table"].replace("workspace.", CAT.upper() + ".")
    receipt["receipt_sha256"] = candidate._digest({k: v for k, v in receipt.items() if k != "receipt_sha256"})
    frames = {name: Frame(store, [("27.00",)], "amount string") for name in ("order_state", "minute_metrics")}
    with pytest.raises(ValueError, match="isolated"):
        candidate.prepare_candidate_plan(frames, receipt, CAT, "stream")


def test_writer_change_does_not_leave_an_unreviewed_candidate(monkeypatch, tmp_path):
    store, review, _ = planned_stream(monkeypatch)
    before = list(store.writes)
    writer = Path(candidate.__file__)
    replacement = tmp_path / writer.name
    replacement.write_bytes(writer.read_bytes() + b"\n")
    for module in review["receipt"]["module_sha256"]:
        (tmp_path / module).write_bytes(writer.with_name(module).read_bytes())
    monkeypatch.setattr(candidate, "__file__", str(replacement))
    with pytest.raises((ValueError, RuntimeError)):
        refresh.apply_candidate_refresh(store, review, APPROVAL, True)
    assert before == store.writes
