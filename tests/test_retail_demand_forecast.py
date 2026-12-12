"""Check the forecast's pinned inputs, coverage requirement and publication gate."""

from datetime import date
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0, str(NOTEBOOKS))
import retail_demand_forecast as forecast
sys.path.pop(0)

ORIGIN = date(2026, 12, 10)
COMMITTED = ("v4", "generation-42")
VERSIONS = {"fact_orders": 8, "fact_order_items": 13, "dim_products": 4}


def test_pinning_reuses_scoring_orders_and_proves_one_generation():
    spark = Mock()
    spark.sql.side_effect = [
        SimpleNamespace(first=lambda: SimpleNamespace(version=13)), None,
        SimpleNamespace(first=lambda: SimpleNamespace(version=4)), None,
    ]
    publication = Mock(return_value=COMMITTED)
    assert forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, publication) == VERSIONS
    calls = [call.args[0] for call in spark.sql.call_args_list]
    assert all("fact_orders" not in query for query in calls)
    assert "ml_input_fact_order_items" in calls[1] and calls[1].endswith("VERSION AS OF 13")
    assert "ml_input_dim_products" in calls[3] and calls[3].endswith("VERSION AS OF 4")
    assert publication.call_count == 2


def test_pinning_rejects_missing_snapshot_or_different_curation():
    spark = Mock()
    spark.sql.return_value.first.return_value = SimpleNamespace(version=1)
    changed = ("v4", "another-generation")
    with pytest.raises(RuntimeError, match="changed while pinning"):
        forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, Mock(side_effect=[COMMITTED, changed]))
    spark.sql.return_value.first.return_value = None
    with pytest.raises(RuntimeError, match="invalid forecast source snapshot"):
        forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, lambda: COMMITTED)


def test_missing_certified_date_aborts_zero_filling():
    spark = Mock()
    spark.sql.return_value.first.return_value = SimpleNamespace(observed_days=83)
    with pytest.raises(RuntimeError, match="uninterrupted certified"):
        forecast.require_forecast_coverage(spark, "workspace.retail_monitoring", ORIGIN)
    spark.sql.return_value.first.return_value = SimpleNamespace(observed_days=84)
    forecast.require_forecast_coverage(spark, "workspace.retail_monitoring", ORIGIN)
    assert spark.sql.call_args.kwargs["args"] == {"origin": ORIGIN}


@pytest.mark.parametrize(("observations", "current", "error"), [
    (dict(total=2, unique_products=2, forecasts=2, products=2, invalid=0), COMMITTED, None),
    (dict(total=2, unique_products=2, forecasts=2, products=2, invalid=1), COMMITTED, "incomplete"),
    (dict(total=2, unique_products=1, forecasts=1, products=1, invalid=0), COMMITTED, "ambiguous"),
    (dict(total=2, unique_products=2, forecasts=1, products=1, invalid=0), COMMITTED, "incomplete"),
    (dict(total=0, unique_products=0, forecasts=0, products=0, invalid=0), COMMITTED, "incomplete"),
    (dict(total=2, unique_products=2, forecasts=2, products=2, invalid=0), ("v4", "NEW"), "changed"),
])
def test_check_candidate_before_overwriting_existing_forecast(observations, current, error):
    spark, candidate = Mock(), Mock()
    spark.sql.side_effect = [candidate, SimpleNamespace(first=lambda: SimpleNamespace(**observations))]
    args = (spark, "workspace.retail_ml.demand_forecast", "reviewed query", ORIGIN, VERSIONS, COMMITTED, lambda: current)
    writer = candidate.write.format.return_value.mode.return_value.option.return_value
    if error:
        with pytest.raises(RuntimeError, match=error):
            forecast.publish_forecast(*args)
        writer.saveAsTable.assert_not_called()
    else:
        forecast.publish_forecast(*args)
        writer.saveAsTable.assert_called_once_with("workspace.retail_ml.demand_forecast")
    assert spark.sql.call_args_list[0].kwargs["args"] == {
        "as_of": ORIGIN,
        "orders_version": 8,
        "order_items_version": 13,
        "products_version": 4,
        "curation_version": "v4",
        "publication_id": "generation-42",
    }


def test_runtime_rejects_mixed_stale_or_invalid_forecast_lineage(monkeypatch):
    spark = Mock()
    spark.sql.return_value.first.return_value = SimpleNamespace(observed_days=84)
    publication = SimpleNamespace(status="PUBLISHED", published_version=COMMITTED[0], publication_id=COMMITTED[1])
    readback = Mock(return_value=publication)
    monkeypatch.setattr(forecast, "read_publication", readback)
    row = dict(forecast_origin=ORIGIN, curation_version=COMMITTED[0], curation_publication_id=COMMITTED[1],
               orders_delta_version=8, order_items_delta_version=13, products_delta_version=4)
    for invalid in ([], [row, dict(row, products_delta_version=5)], [dict(row, curation_publication_id="OLD")],
                    [dict(row, orders_delta_version=-1)]):
        spark.sql.return_value.collect.return_value = [SimpleNamespace(**item) for item in invalid]
        with pytest.raises(RuntimeError, match="lineage"):
            forecast.verified_forecast_product_version(spark, "workspace")

    spark.sql.return_value.collect.return_value = [SimpleNamespace(**row)]
    assert forecast.verified_forecast_product_version(spark, "workspace") == 4
    readback.side_effect = [publication, SimpleNamespace(status="VERIFYING")]
    with pytest.raises(RuntimeError, match="changed"):
        forecast.verified_forecast_product_version(spark, "workspace")
