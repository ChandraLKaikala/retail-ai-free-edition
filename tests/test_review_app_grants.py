from pathlib import Path
from types import SimpleNamespace as NS
import runpy

import pytest


ROOT = Path(__file__).resolve().parents[1]
audit = runpy.run_path(str(ROOT / "scripts/review_app_grants.py"), run_name="retail_app_audit")


def fixture(grants, page=None):
    def read(kind, target, *, principal):
        assert principal == "fixture"
        privileges = [NS(privilege=NS(value=value)) for value in grants.get(target, [])]
        return NS(next_page_token=page, privilege_assignments=[NS(privileges=privileges)])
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
