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


def test_pinning_reuses_scoring_orders_and_proves_one_generation(monkeypatch):
    spark = Mock()
    identities = {"fact_order_items": "items", "dim_products": "products"}
    def pin(_spark, name):
        table = name.rsplit(".", 1)[1]
        return {"table": name, "version": VERSIONS[table], "table_id": identities[table]}
    monkeypatch.setattr(forecast, "table_pin", pin)
    publication = Mock(return_value=COMMITTED)
    assert forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, publication) == VERSIONS
    calls = [call.args[0] for call in spark.sql.call_args_list]
    assert all("fact_orders" not in query for query in calls)
    assert "ml_input_fact_order_items" in calls[0] and calls[0].endswith("VERSION AS OF 13")
    assert "ml_input_dim_products" in calls[1] and calls[1].endswith("VERSION AS OF 4")
    assert publication.call_count == 2


def test_pinning_rejects_missing_snapshot_or_different_curation(monkeypatch):
    spark = Mock()
    changed = ("v4", "another-generation")
    with monkeypatch.context() as patch:
        patch.setattr(forecast, "table_pin", lambda _, name: {"table": name, "version": 1, "table_id": name})
        with pytest.raises(RuntimeError, match="changed while pinning"):
            forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, Mock(side_effect=[COMMITTED, changed]))
    spark.sql.return_value.first.return_value = None
    with pytest.raises(RuntimeError, match="native Delta tables"):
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
    (dict(total=2, unique_products=2, forecasts=2, products=2, invalid=0, unexpected_products=1), COMMITTED, "incomplete"),
    (dict(total=2, unique_products=1, forecasts=1, products=1, invalid=0), COMMITTED, "ambiguous"),
    (dict(total=2, unique_products=2, forecasts=1, products=1, invalid=0), COMMITTED, "incomplete"),
    (dict(total=0, unique_products=0, forecasts=0, products=0, invalid=0), COMMITTED, "incomplete"),
    (dict(total=2, unique_products=2, forecasts=2, products=2, invalid=0), ("v4", "NEW"), "changed"),
])
def test_check_candidate_before_overwriting_existing_forecast(observations, current, error, monkeypatch):
    archive = Mock()
    monkeypatch.setattr(forecast, "preserve_issue", archive)
    spark, candidate = Mock(), Mock()
    spark.catalog.tableExists.return_value = False
    spark.sql.side_effect = [candidate, SimpleNamespace(first=lambda: SimpleNamespace(**({"unexpected_products": 0} | observations)))]
    args = (spark, "workspace.retail_ml.demand_forecast", "reviewed query", ORIGIN, VERSIONS, COMMITTED, lambda: current)
    writer = candidate.write.format.return_value.mode.return_value.option.return_value
    if error:
        with pytest.raises(RuntimeError, match=error):
            forecast.publish_forecast(*args)
        writer.saveAsTable.assert_not_called()
        archive.assert_not_called()
    else:
        forecast.publish_forecast(*args)
        writer.saveAsTable.assert_called_once_with("workspace.retail_ml.demand_forecast")
        archive.assert_called_once_with(spark, "workspace.retail_ml.demand_forecast")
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
    monkeypatch.setattr(forecast, "table_pin", lambda _, name: {
        "table": name, "version": 13 if name.endswith(".fact_order_items") else 9, "table_id": name,
    })
    row = dict(forecast_origin=ORIGIN, curation_version=COMMITTED[0], curation_publication_id=COMMITTED[1],
               orders_delta_version=8, order_items_delta_version=13, products_delta_version=4)
    for invalid in ([], [row, dict(row, products_delta_version=5)], [dict(row, curation_publication_id="OLD")],
                    [dict(row, orders_delta_version=-1)], [dict(row, orders_delta_version=10)],
                    [dict(row, order_items_delta_version=14)], [dict(row, products_delta_version=10)]):
        spark.sql.return_value.collect.return_value = [SimpleNamespace(**item) for item in invalid]
        with pytest.raises(RuntimeError, match="lineage"):
            forecast.verified_forecast_input_versions(spark, "workspace")

    spark.sql.return_value.collect.return_value = [SimpleNamespace(**row)]
    assert forecast.verified_forecast_input_versions(spark, "workspace") == (9, 4)
    readback.side_effect = [publication, SimpleNamespace(status="VERIFYING")]
    with pytest.raises(RuntimeError, match="changed"):
        forecast.verified_forecast_input_versions(spark, "workspace")


def test_first_issue_is_preserved_before_replacing_active_and_after_success(monkeypatch):
    events = []
    table = "workspace.retail_ml.demand_forecast"
    spark, candidate = Mock(), Mock()
    spark.table.return_value.columns = ["forecast_origin"]
    spark.sql.side_effect = [candidate, SimpleNamespace(first=lambda: SimpleNamespace(
        total=2, unique_products=2, forecasts=2, products=2, invalid=0, unexpected_products=0))]
    candidate.write.format.return_value.mode.return_value.option.return_value.saveAsTable.side_effect = (
        lambda name: events.append(("publish", name)))
    monkeypatch.setattr(forecast, "preserve_issue", lambda _, name: events.append(("retain", name)))
    forecast.publish_forecast(spark, table, "candidate", ORIGIN, VERSIONS, COMMITTED, lambda: COMMITTED)
    assert events == [("retain", table), ("publish", table), ("retain", table)]


def test_issue_sql_preserves_first_complete_origin_and_rejects_corrupt_evidence(monkeypatch):
    import sqlite3
    spark = Mock()
    spark.sql.side_effect = [SimpleNamespace(first=lambda: SimpleNamespace(total=2, products=2, origins=1, invalid=0)), None, None]
    table = "workspace.retail_ml.demand_forecast"
    pin = Mock(return_value={"table": table, "version": 3, "table_id": "first"})
    monkeypatch.setattr(forecast, "table_pin", pin)
    forecast.preserve_issue(spark, table)
    statement = spark.sql.call_args.args[0]
    assert statement.lstrip().startswith("INSERT INTO")
    statement = statement.replace(" BY NAME", "").replace(table+"_issues", "issues").replace(table+" VERSION AS OF 3", "active")
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE active(product_id, forecast_origin, predicted_units)")
        db.execute("CREATE TABLE issues AS SELECT * FROM active")
        db.executemany("INSERT INTO active VALUES (?,1,10)", [("a",), ("b",)])
        db.execute(statement)
        db.execute("UPDATE active SET predicted_units=20")
        db.execute("INSERT INTO active VALUES ('c',1,30)")
        db.execute(statement)
        assert db.execute("SELECT predicted_units FROM issues").fetchall() == [(10,), (10,)]
        db.execute("UPDATE active SET forecast_origin=2")
        db.execute(statement)
        assert db.execute("SELECT COUNT(*) FROM issues").fetchone()[0] == 5
    pin.side_effect = ValueError("Invalid Delta version")
    with pytest.raises(ValueError, match="Delta version"):
        forecast.preserve_issue(spark, table)


@pytest.mark.parametrize("bad_origin", ["2026-12-10", None, 1])
def test_coverage_rejects_nonbusiness_dates_before_warehouse_access(bad_origin):
    spark = Mock()
    with pytest.raises(ValueError, match="business date"):
        forecast.require_forecast_coverage(spark, "workspace.retail_monitoring", bad_origin)
    spark.sql.assert_not_called()


@pytest.mark.parametrize("archive_support", [
    None,
    {"total": 0, "products": 0, "origins": 0, "invalid": 0},
    {"total": 2, "products": 1, "origins": 1, "invalid": 0},
    {"total": 2, "products": 2, "origins": 2, "invalid": 0},
    {"total": 2, "products": 2, "origins": 1, "invalid": 1},
])
def test_issue_archive_validates_the_pinned_population_before_mutation(archive_support, monkeypatch):
    spark = Mock()
    spark.sql.side_effect = [
        SimpleNamespace(first=lambda: SimpleNamespace(**archive_support) if archive_support else None),
    ]
    monkeypatch.setattr(forecast, "table_pin", lambda _, table: {"table": table, "version": 3, "table_id": "first"})
    with pytest.raises(RuntimeError, match="archive"):
        forecast.preserve_issue(spark, "workspace.retail_ml.demand_forecast")
    assert all(call.args[0].strip().startswith(("SELECT", "DESCRIBE")) for call in spark.sql.call_args_list)


def test_real_forecast_candidate_rejects_mismatched_support_and_lineage(tmp_path, monkeypatch):
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("Retail forecast support")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.warehouse.dir", str(tmp_path)).getOrCreate())
    archive = Mock()
    monkeypatch.setattr(forecast, "preserve_issue", archive)
    try:
        spark.sql("SELECT id AS product_id FROM range(2)").createOrReplaceTempView("ml_input_dim_products")
        current_candidate = [
            ("product_id", "id"), ("holdout_days", "7"), ("backtest_days", "21"), ("forecast_days", "30"),
            ("predicted_units", "1"), ("backtest_mae", "0D"), ("flat_mae", "0D"),
            ("seasonal_mae", "0D"), ("last_week_mae", "0D"), ("holdout_units", "1"),
            ("holdout_wape", "0D"), ("holdout_mean_signed_error", "0D"),
            ("forecast_origin", ":as_of"), ("forecast_start", "date_add(:as_of,1)"),
            ("forecast_end", "date_add(:as_of,30)"), ("source_start", "date_sub(:as_of,83)"),
            ("forecast_period", "'next_30d'"), ("forecast_method", "'8_week_mean'"), ("curation_version", ":curation_version"),
            ("curation_publication_id", ":publication_id"), ("orders_delta_version", ":orders_version"),
            ("order_items_delta_version", ":order_items_version"), ("products_delta_version", ":products_version"),
        ]
        cases = [
            {"product_id": "id+1"},
            {"forecast_method": "'unknown'"},
            {"forecast_method": "'last_week_repeat'", "flat_mae": "1D", "last_week_mae": "3D"},
            {"backtest_mae": "2D", "flat_mae": "1D"},
            {"predicted_units": "CAST('Infinity' AS DOUBLE)"},
            {"holdout_units": "CAST('NaN' AS DOUBLE)"},
            {"forecast_origin": "date_sub(:as_of,1)"},
            {"curation_publication_id": "'stale'"},
            {"forecast_end": "date_add(:as_of,29)"},
            {"orders_delta_version": "888"},
            {"backtest_mae": "CAST('NaN' AS DOUBLE)"},
            {"holdout_mean_signed_error": "CAST('Infinity' AS DOUBLE)"},
            {"holdout_units": "0"},
            {"holdout_wape": "CAST(NULL AS DOUBLE)"},
        ]
        for changes in cases:
            projection = ", ".join(f"{changes.get(key, default)} AS {key}" for key, default in current_candidate)
            with pytest.raises(RuntimeError, match="incomplete") as rejected:
                forecast.publish_forecast(spark, "workspace.retail_ml.demand_forecast",
                                           f"SELECT {projection} FROM range(2)", ORIGIN, VERSIONS,
                                           COMMITTED, lambda: COMMITTED)
            assert rejected.type is RuntimeError, changes
            archive.assert_not_called()
    finally:
        spark.stop()


def test_forecast_additional_sources_cannot_rotate_under_same_version(monkeypatch):
    spark = Mock()
    spark.sql.return_value.first.return_value = SimpleNamespace(version=7)
    ids = {
        "workspace.retail_silver.fact_order_items": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "workspace.retail_silver.dim_products": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
    }

    def pin(_spark, table):
        return {"table": table, "version": 7, "table_id": ids[table]}

    def sql(statement):
        if statement.startswith("CREATE"):
            ids["workspace.retail_silver.fact_order_items"] = "cccccccc-cccc-cccc-cccc-cccccccccccc"
        return SimpleNamespace(first=lambda: SimpleNamespace(version=7))

    monkeypatch.setattr(forecast, "table_pin", pin, raising=False)
    spark.sql.side_effect = sql
    with pytest.raises(RuntimeError, match="forecast source identity"):
        forecast.pinned_forecast_versions(spark, "workspace", 8, COMMITTED, lambda: COMMITTED)


def test_forecast_lineage_and_product_validation_use_one_pinned_generation(monkeypatch):
    spark = Mock()
    publication = SimpleNamespace(status="PUBLISHED", published_version=COMMITTED[0], publication_id=COMMITTED[1])
    monkeypatch.setattr(forecast, "read_publication", lambda *_: publication)
    forecast_table = "workspace.retail_ml.demand_forecast"
    product_table = "workspace.retail_silver.dim_products"
    forecast_pin = {"table": forecast_table, "version": 3, "table_id": "forecast"}
    product_pin = {"table": product_table, "version": 9, "table_id": "products"}
    order_table = "workspace.retail_silver.fact_orders"
    order_item_table = "workspace.retail_silver.fact_order_items"
    order_pin = {"table": order_table, "version": 9, "table_id": "orders"}
    order_item_pin = {"table": order_item_table, "version": 14, "table_id": "items"}
    pins = {forecast_table: forecast_pin, product_table: product_pin,
            order_table: order_pin, order_item_table: order_item_pin}
    monkeypatch.setattr(forecast, "table_pin", lambda _, name: pins[name])
    spark.sql.return_value.collect.return_value = [SimpleNamespace(
        forecast_origin=ORIGIN, curation_version=COMMITTED[0], curation_publication_id=COMMITTED[1],
        orders_delta_version=8, order_items_delta_version=13, products_delta_version=4,
    )]
    spark.sql.return_value.first.return_value = SimpleNamespace(observed_days=84)
    version, product_version = forecast.verified_forecast_input_versions(spark, "workspace")
    assert (version, product_version) == (3, 4)
    assert "demand_forecast VERSION AS OF 3" in spark.sql.call_args_list[0].args[0]

    calls = iter([forecast_pin, order_pin, order_item_pin, product_pin,
                  {**forecast_pin, "table_id": "replacement"}])
    monkeypatch.setattr(forecast, "table_pin", lambda *_: next(calls))
    with pytest.raises(RuntimeError, match="forecast table identity"):
        forecast.verified_forecast_input_versions(spark, "workspace")

    calls = iter([forecast_pin, order_pin, order_item_pin, product_pin, forecast_pin,
                  order_pin, {**order_item_pin, "table_id": "replacement"}])
    monkeypatch.setattr(forecast, "table_pin", lambda *_: next(calls))
    with pytest.raises(RuntimeError, match="forecast source identity"):
        forecast.verified_forecast_input_versions(spark, "workspace")


def test_archive_does_not_write_after_same_version_table_replacement(monkeypatch):
    spark = Mock()
    table = "workspace.retail_ml.demand_forecast"
    old = {"table": table, "version": 3, "table_id": "old"}
    monkeypatch.setattr(forecast, "table_pin", Mock(side_effect=[old, dict(old, table_id="changed")]))
    spark.sql.return_value.first.return_value = SimpleNamespace(version=3, total=2, products=2, origins=1, invalid=0)
    with pytest.raises(RuntimeError, match="forecast.*identity"):
        forecast.preserve_issue(spark, table)
    assert all(call.args[0].strip().startswith(("SELECT", "DESCRIBE")) for call in spark.sql.call_args_list)


def test_archive_rejects_malformed_scalar_evidence_before_mutation(monkeypatch):
    spark = Mock()
    table = "workspace.retail_ml.demand_forecast"
    monkeypatch.setattr(forecast, "table_pin", lambda *_: {"table": table, "version": 3, "table_id": "first"})
    spark.sql.return_value.first.return_value = SimpleNamespace(version=3, total=2, products=2.0, origins=True, invalid=False)
    with pytest.raises(RuntimeError, match="archive"):
        forecast.preserve_issue(spark, table)
    assert all(call.args[0].strip().startswith(("SELECT", "DESCRIBE")) for call in spark.sql.call_args_list)


def test_forecast_preflight_rejects_boolean_counts_from_sql(monkeypatch):
    spark, candidate = Mock(), Mock()
    spark.catalog.tableExists.return_value = False
    spark.sql.side_effect = [candidate, SimpleNamespace(first=lambda: SimpleNamespace(
        total=1, unique_products=True, forecasts=1.0, products=1, invalid=False, unexpected_products=0))]
    mock_archive = Mock()
    monkeypatch.setattr(forecast, "preserve_issue", mock_archive)
    with pytest.raises(RuntimeError, match="incomplete"):
        forecast.publish_forecast(spark, "workspace.retail_ml.demand_forecast", "candidate",
                                  ORIGIN, VERSIONS, COMMITTED, lambda: COMMITTED)
    assert not candidate.write.mock_calls
    mock_archive.assert_not_called()


def test_holdout_error_bounds_for_nonnegative_daily_unit_forecasts(tmp_path):
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("Retail forecast holdout")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.warehouse.dir", str(tmp_path)).getOrCreate())
    try:
        rows = spark.sql(f"""
            SELECT example, ({forecast.invalid_forecast_evidence()}) AS invalid
            FROM (SELECT *, 0D backtest_mae, 0D flat_mae, 0D seasonal_mae, 0D last_week_mae,
                         '8_week_mean' forecast_method, 1 predicted_units
                  FROM VALUES
                     ('no demand', 0, 0D, NULL),
                     ('negative demand estimate', 0, -1D, NULL),
                     ('perfect', 7, 0D, 0D),
                     ('all missed', 7, -1D, 1D),
                     ('disjoint', 7, 0D, 2D),
                     ('below bias', 7, 1D, 0.5D),
                     ('above combined units', 7, 1D, 4D),
                     ('negative implied total', 7, -2D, 2D),
                     ('large overestimate', 7, 20D, 20D)
                  AS samples(example, holdout_units, holdout_mean_signed_error, holdout_wape))
        """).collect()
        assert {r.example for r in rows if r.invalid} == {
            "negative demand estimate", "below bias", "above combined units", "negative implied total"}
        assert all(type(r.invalid) is bool for r in rows)
    finally:
        spark.stop()
