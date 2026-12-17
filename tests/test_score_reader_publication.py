"""Use the actual evaluation reader with a committed marker and versioned score fixtures."""
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest


def snapshot(monkeypatch, rows):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"))
    from retail_agent_contract import evaluation_data_identity
    from retail_score_contract import pin_score_views

    spark = Mock()
    spark.table.return_value.columns = ["publication_id", "status", "published_version", "candidate_version"]
    marker = NS(publication_id="new", status="PUBLISHED", candidate_version="v4",
                published_version="v4", batch_ids=None)

    def query(statement, **kwargs):
        if "curation_publication" in statement:
            return NS(collect=lambda: [marker])
        if statement.startswith("DESCRIBE HISTORY"):
            return NS(first=lambda: NS(version=88))
        if statement.strip().startswith("SELECT"):
            assert "churn_predictions VERSION AS OF 88" in statement and "LIMIT 2" in statement
            return NS(collect=lambda: [NS(scoring_publication_id=p, scoring_run_id=r) for p, r in rows])
        assert statement.startswith("CREATE OR REPLACE TEMP VIEW")

    spark.sql.side_effect = query
    return spark, evaluation_data_identity, pin_score_views


@pytest.mark.parametrize("rows", [
    [], [("old", "scores")], [(None, "scores")], [("new", None)], [("new", " ")],
    [("new", "scores"), ("old", "scores")], [("new", "scores"), ("new", "other")],
])
def test_evaluation_and_views_reject_unrelated_or_mixed_scores(monkeypatch, rows):
    spark, identity, pin = snapshot(monkeypatch, rows)
    for read in (identity, pin):
        with pytest.raises(RuntimeError, match="score generation"):
            read(spark, "workspace")
    assert all("CREATE" not in call.args[0] for call in spark.sql.call_args_list)


def test_one_current_generation_binds_the_physical_score_snapshot(monkeypatch):
    spark, identity, pin = snapshot(monkeypatch, [("new", "scores")])
    assert identity(spark, "workspace") == ("new", 88)
    assert pin(spark, "workspace") == 88
    assert any("churn_predictions VERSION AS OF 88" in call.args[0]
               for call in spark.sql.call_args_list if call.args[0].startswith("CREATE"))


def test_marker_rotation_invalidates_pins_before_joining_customers(monkeypatch):
    spark, _, pin = snapshot(monkeypatch, [("new", "scores")])
    with pytest.raises(RuntimeError, match="before pinning"):
        pin(spark, "workspace", expected_publication="older")
    from retail_publication import published_frame
    with pytest.raises(RuntimeError, match="dashboard"):
        published_frame(spark, "workspace.retail_monitoring.curation_publication",
                        "SELECT * FROM pinned_customer_segments", expected_publication="older")
    assert not any("pinned_customer_segments" in c.args[0] for c in spark.sql.call_args_list)
