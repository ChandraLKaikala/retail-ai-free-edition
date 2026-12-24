"""Migrate the reviewed score monitor without silently overwriting custom SQL."""
from pathlib import Path
import runpy
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

NB = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse"


def test_monitoring_view_uses_single_latest_release_per_model():
    ns = runpy.run_path(str(NB / "retail_score_contract.py"))
    previous, current = ns["monitoring_queries"]("workspace")
    import hashlib
    assert hashlib.sha256(previous.encode()).hexdigest() == "852661ea1fd3f590deac874e9e0774ac66cdb86363368a26eae9ad686d0362b1"
    assert "row_number()" not in current
    assert "dense_rank()" in current
    assert "count(*) OVER" in current


@pytest.mark.parametrize("state", ["absent", "owned", "old_tie_safe", "current", "custom", "foreign", "hidden"])
def test_monitor_migration_is_scoped_and_preserves_custom_definitions(state):
    ns = runpy.run_path(str(NB / "retail_score_contract.py"))
    previous, current = ns["monitoring_queries"]("workspace")
    spark = Mock()
    spark.catalog.tableExists.return_value = state != "absent"
    _, old_tie_safe = ns["monitoring_queries"]("workspace", require_nonfuture=False)
    definition = {"current": current, "custom": "SELECT 1", "hidden": None,
                  "old_tie_safe": old_tie_safe}.get(state, previous)
    spark.sql.return_value.collect.return_value = [SimpleNamespace(definition=definition,owned=state!="foreign")]
    ns["ensure_monitoring_view"](spark, "workspace")
    mutations = [call.args[0] for call in spark.sql.call_args_list if call.args[0].startswith(("ALTER", "CREATE"))]
    if state == "absent":
        assert mutations == ["CREATE VIEW IF NOT EXISTS workspace.retail_gold.active_model_monitoring AS " + current]
    elif state in {"owned", "old_tie_safe"}:
        assert mutations == ["ALTER VIEW workspace.retail_gold.active_model_monitoring AS " + current]
    else:
        assert not mutations


def test_tied_latest_metrics_are_unknown_without_losing_the_score_row():
    import json
    import sqlite3

    ns = runpy.run_path(str(NB / "retail_score_contract.py"))
    _, current = ns["monitoring_queries"]("workspace")
    db = sqlite3.connect(":memory:")
    db.create_function("get_json_object", 2, lambda raw, path: json.loads(raw)["churn_model"][path.split(".")[-1]])
    db.execute("CREATE TABLE releases(payload, published_at)")
    for run, stamp in [("tie", 2), ("tie", 2), ("tie", 1), ("good", 3), ("good", 2), ("undated", None), ("future", 11), ("future", 3)]:
        db.execute("INSERT INTO releases VALUES (?,?)",
                   (json.dumps({"churn_model": {"run_id": run, "version": "15"}, "stamp": stamp}), stamp))
    join = current[current.index(" LEFT JOIN ("):].replace("workspace.retail_ml.verified_releases", "releases")
    join = join.replace("current_timestamp()", "fixture_observation_time()")
    db.create_function("fixture_observation_time", 0, lambda: 10)
    result = db.execute("""WITH scores(model_run_id, model_version) AS (
        VALUES ('tie','15'),('good','15'),('missing','15'),('undated','15'),('future','15'))
        SELECT model_run_id, r.payload FROM scores s""" + join)
    assert sorted((run, json.loads(value)["stamp"] if value else None) for run, value in result) == [
        ("future", None), ("good", 3), ("missing", None), ("tie", None), ("undated", None)]
