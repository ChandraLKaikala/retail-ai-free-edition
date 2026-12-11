import json
import sqlite3
from pathlib import Path


def dashboard_query(name, table):
    path = Path(__file__).resolve().parents[1] / "dashboards/retail_gold_explorer.lvdash.json"
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    dataset = next(item for item in dashboard["datasets"] if item["name"] == name)
    return dataset["queryLines"][0].replace(f"`workspace`.`retail_ml`.`{table}`", table).replace("AS STRING", "AS TEXT")


def test_forecast_metrics_report_denominator_and_keep_unweighted_product_mean():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE demand_forecast(forecast_method, holdout_days,holdout_wape,holdout_mean_signed_error)")
    db.executemany("INSERT INTO demand_forecast VALUES (?,?,?,?)", [
        ("mean",7,.1,2), ("mean",7,.5,-1), ("mean",7,None,2), ("mean",21,.95,200)])
    assert db.execute(dashboard_query("forecast_accuracy","demand_forecast")).fetchall() == [
        ("mean",3,2,30.0,1.0)]


def test_cohort_metrics_ignore_unobserved_labels_and_keep_models_separate():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE churn_monitor_sample(feature_cutoff, model_version, actual,predicted)")
    db.executemany("INSERT INTO churn_monitor_sample VALUES (?,?,?,?)", [
        ("2026-12-10","15",None,1), ("2026-11-10","15",1,1),
        ("2026-11-10","15",0,1), ("2026-11-10","15",None,1), ("2026-11-10","14",0,0)])
    assert db.execute(dashboard_query("customer_cohort_outcomes","churn_monitor_sample")).fetchall() == [
        ("2026-12-10","15",1,0,None,None), ("2026-11-10","14",1,1,0.0,None),
        ("2026-11-10","15",3,2,50.0,2/3)]
