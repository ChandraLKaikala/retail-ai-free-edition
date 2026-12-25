"""Exercise operator scripts without a workspace or SDK dependency."""
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"


@pytest.fixture
def reader(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    monkeypatch.setitem(sys.modules, "databricks.sdk", NS(WorkspaceClient=None))
    select = NS(value="SELECT")
    monkeypatch.setitem(sys.modules, "databricks.sdk.service.catalog",
                        NS(PermissionsChange=NS, Privilege=NS(SELECT=select)))
    prepare = runpy.run_path(str(SCRIPTS / "prepare_score_readers.py"))["prepare"]
    sql = Mock(return_value=[["2", "2", "0", "1"]])
    scope = prepare.__globals__
    scope["execute_reader_statement"] = sql
    query = "SELECT 'ANM-' FROM workspace.retail_ml.churn_predictions"
    scope["output_queries"] = lambda _: {"anomaly_events": query}
    client = Mock()
    client.tables.get.return_value = NS(table_id="scores", view_definition=query,
                                        columns=[NS(name="scoring_run_id"), NS(name="segment_label")])
    return client, lambda: prepare(client, "warehouse", "workspace"), select


def page(*grants, token=None):
    return NS(privilege_assignments=list(grants), next_page_token=token)


def test_hidden_second_page_grant_blocks_permissions(reader):
    client, prepare, select = reader
    def read(kind, name, **kwargs):
        if name.endswith("active_anomaly_events"):
            if kwargs.get("page_token") is None:
                return page(token="next")
            return page(NS(principal="unexpected", privileges=[select]))
        return page()
    client.grants.get.side_effect = read
    with pytest.raises(RuntimeError, match="unrecognized"):
        prepare()
    client.grants.update.assert_not_called()


def test_stale_principal_never_receives_select(reader):
    client, prepare, select = reader
    history = iter([page(NS(principal="revoked", privileges=[select])), page(), page()])
    client.grants.get.side_effect = lambda _, name, **kw: next(history) if name.endswith(".anomaly_events") else page()
    with pytest.raises(RuntimeError, match="changed"):
        prepare()
    client.grants.update.assert_not_called()


def test_changed_event_prefix_is_not_the_approved_view(reader):
    client, prepare, _ = reader
    client.grants.get.return_value = page()
    client.tables.get.return_value.view_definition = client.tables.get.return_value.view_definition.lower()
    with pytest.raises(RuntimeError, match="definition"):
        prepare()


@pytest.mark.parametrize("extra", [
    {"schema": NS(column_count=2)},
    {"schema": NS(column_count=1, columns=[NS(position=1)])},
    {"chunks": [NS(row_offset=1, row_count=1, chunk_index=0)]},
    {"format": NS(value="ARROW_STREAM")},
])
def test_conflicting_sdk_metadata_cannot_certify_inventory(extra):
    check = runpy.run_path(str(SCRIPTS / "warehouse_inline_rows.py"))["checked_inline_rows"]
    reply = NS(result=NS(data_array=[["run"]]), manifest=NS(truncated=False, total_row_count=1, **extra))
    with pytest.raises(RuntimeError, match="incomplete"):
        check(reply, "incomplete", require_manifest=True)


def test_recent_failed_registration_shares_old_run(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    review = runpy.run_path(str(SCRIPTS / "review_ml_retention.py"))["review"]
    review.__globals__["read_inventory"] = lambda *_: []
    monkeypatch.setattr(review.__globals__["time"], "time", lambda: 10_000_000)
    client = Mock()
    versions = [NS(version=i, created_at=stamp, status="FAILED_REGISTRATION", run_id="same")
                for i, stamp in enumerate((1, 9_999_999_999), 1)]
    client.model_versions.list.side_effect = [[versions[0]], [versions[1]]]
    assert review(client, "warehouse", "workspace") == ([], [])


def test_foreign_grants_cannot_satisfy_app_identity():
    audit = runpy.run_path(str(SCRIPTS / "review_app_grants.py"))
    client = Mock()
    client.grants.get_effective.return_value = page(NS(principal="other", privileges=[NS(privilege=NS(value="SELECT"))]))
    with pytest.raises(RuntimeError, match="principal"):
        audit["effective_access"](client, "table", "workspace.retail_gold.example", "app")


def test_consumer_json_overflow_is_rejected(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "RetailAI_EndToEnd_Lakehouse"))
    read = runpy.run_path(str(SCRIPTS / "prepare_candidate_consumers.py"))["read_json"]
    path = tmp_path / "input.json"
    path.write_text('{"price":1e999}')
    with pytest.raises(ValueError, match="Nonfinite"):
        read(path)


def test_replaced_destination_never_receives_grants(reader):
    client, prepare, select = reader
    table = client.tables.get.return_value
    client.tables.get.side_effect = [table, table, NS(table_id="replacement", view_definition=table.view_definition)]
    client.grants.get.side_effect = lambda _, name, **kw: (
        page(NS(principal="approved", privileges=[select])) if name.endswith(".anomaly_events") else page())
    with pytest.raises(RuntimeError, match="destination changed"):
        prepare()
    client.grants.update.assert_not_called()


def test_existing_grants_are_not_reapplied(reader):
    client, prepare, select = reader
    def read(kind, name, **kwargs):
        if name.endswith("anomaly_events"):
            return page(NS(principal="approved", privileges=[select]))
        return page()
    client.grants.get.side_effect = read
    prepare()
    client.grants.update.assert_not_called()
