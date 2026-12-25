from pathlib import Path
from types import SimpleNamespace as NS
import runpy

import pytest


ROOT = Path(__file__).resolve().parents[1]
audit = runpy.run_path(str(ROOT / "scripts/review_app_grants.py"), run_name="retail_app_audit")


def fixture(grants, page=None):
    def read(kind, target, *, principal, max_results, page_token):
        assert (principal, max_results) == ("fixture", 0)
        privileges = [NS(privilege=NS(value=value)) for value in grants.get(target, [])]
        return NS(next_page_token=page, privilege_assignments=[NS(principal=principal, privileges=privileges)])
    return NS(grants=NS(get_effective=read), apps=NS(get=lambda name: NS(
        service_principal_client_id="fixture", app_status=NS(state=NS(value="UNAVAILABLE")),
        active_deployment=None,
    )))


def test_live_acl_inventory_identifies_missing_and_stale_reads():
    tables = audit["app_tables"]((ROOT / "extensions/app/app.py").read_text(encoding="utf-8"))
    assert len(tables) == 11 and "retail_monitoring.curation_publication" in tables
    stale = "workspace.retail_ml.anomaly_scores"
    result = audit["review"](fixture({"workspace": ["USE_CATALOG"],
        "workspace.retail_ml": ["USE_SCHEMA", "CREATE_TABLE"], stale: ["SELECT"],
    }), "workspace", {"retail_ml.churn_predictions"})
    assert result["required_tables"] == 1
    assert result["missing"] == [{"object": "workspace.retail_ml.churn_predictions", "privileges": ["SELECT"]}]
    assert {row["object"]: row["privileges"] for row in result["extra"]} == {
        "workspace.retail_ml": ["CREATE_TABLE"], stale: ["SELECT"],
    }
    assert not result["active_snapshot_present"]
    with pytest.raises(RuntimeError, match="incomplete"):
        audit["review"](fixture({}, page="continuation"), "workspace", {"retail_ml.churn_predictions"})


def test_missing_app_runtime_status_does_not_hide_grant_discrepancies():
    client = fixture({})
    client.apps.get = lambda _: NS(service_principal_client_id="fixture", app_status=None,
                                    active_deployment=None)
    result = audit["review"](client, "workspace", {"retail_ml.churn_predictions"})
    assert result["app_state"] == "UNAVAILABLE"
    assert {"object": "workspace.retail_ml.churn_predictions", "privileges": ["SELECT"]} in result["missing"]


def test_effective_grants_consume_empty_and_inherited_pages():
    tokens = []

    def read(kind, target, *, principal, max_results, page_token):
        assert (kind, target, principal, max_results) == ("table", "workspace.retail_gold.example", "fixture", 0)
        tokens.append(page_token)
        if page_token is None:
            return NS(next_page_token="later", privilege_assignments=[])
        assert page_token == "later"
        return NS(next_page_token=None, privilege_assignments=[NS(principal="fixture", privileges=[NS(privilege=NS(value="SELECT"))])])

    assert audit["effective_access"](NS(grants=NS(get_effective=read)), "table", "workspace.retail_gold.example", "fixture") == {"SELECT"}
    assert tokens == [None, "later"]


@pytest.mark.parametrize("page_token", ["repeat", " ", 42])
def test_invalid_or_repeated_grant_pages_cannot_certify_access(page_token):
    def read(*args, **kwargs):
        return NS(next_page_token=page_token, privilege_assignments=[])

    with pytest.raises(RuntimeError, match="incomplete"):
        audit["effective_access"](NS(grants=NS(get_effective=read)), "table", "workspace.retail_gold.example", "fixture")


def test_grant_readback_rejects_unreviewable_principal_before_fetching_acl():
    client = fixture({})
    client.apps.get = lambda _: NS(service_principal_client_id=" mixed-scope ",
                                    app_status=None, active_deployment=None)
    client.grants.get_effective = lambda *a, **k: pytest.fail("Unsafe principal reached grants query")
    with pytest.raises(RuntimeError, match="service identity"):
        audit["review"](client, "workspace", {"retail_ml.churn_predictions"})


def test_grant_readback_requires_a_typed_privilege_value():
    result = NS(next_page_token=None, privilege_assignments=[NS(principal="fixture", privileges=[NS(privilege=NS(value=None))])])
    client = NS(grants=NS(get_effective=lambda *a, **k: result))
    with pytest.raises(RuntimeError, match="privilege"):
        audit["effective_access"](client, "table", "workspace.retail_ml.churn_predictions", "fixture")


def test_inherited_workspace_access_keeps_every_privilege_and_hides_group_identity():
    client = fixture({})
    client.get_workspace_id = lambda: 27
    direct = client.grants.get_effective

    def read(kind, name, **params):
        assert params["principal"] == "fixture"
        if kind != "catalog":
            return direct(kind, name, **params)
        if params["page_token"] is None:
            return NS(next_page_token="more", privilege_assignments=[
                NS(principal="fixture", privileges=[NS(privilege=NS(value="USE_CATALOG"))])])
        return NS(next_page_token=None, privilege_assignments=[
            NS(principal="_workspace_users_workspace_27", privileges=[
                NS(privilege=NS(value="BROWSE")), NS(privilege=NS(value="CREATE_SCHEMA"))])])

    client.grants.get_effective = read
    report = audit["review"](client, "workspace", {"retail_ml.churn_predictions"})
    assert report["extra"] == [{"object": "workspace", "privileges": ["BROWSE", "CREATE_SCHEMA"]}]
    assert not any(row["object"] == "workspace" for row in report["missing"])
    assert "_workspace_users" not in repr(report)


@pytest.mark.parametrize("identity", ["_workspace_users_workspace_28", "_workspace_users_workspace_027",
                                      "_workspace_users_workspace_27 ", "users", None])
def test_other_groups_and_missing_identity_do_not_certify_coverage(identity):
    client = fixture({})
    client.get_workspace_id = lambda: 27
    client.grants.get_effective = lambda *a, **kw: NS(next_page_token=None, privilege_assignments=[
        NS(principal=identity, privileges=[NS(privilege=NS(value="SELECT"))])])
    with pytest.raises(RuntimeError, match="principal"):
        audit["review"](client, "workspace", {"retail_ml.churn_predictions"})


def test_rotated_application_cannot_certify_previous_service_identity():
    client = fixture({})
    before = client.apps.get("fixture")
    after = NS(**{**vars(before), "service_principal_client_id": "rotation"})
    snapshots = iter([before, after])
    client.apps.get = lambda _: next(snapshots)
    with pytest.raises(RuntimeError, match="changed"):
        audit["review"](client, "workspace", {"retail_ml.churn_predictions"})
