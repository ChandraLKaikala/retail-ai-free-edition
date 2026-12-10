"""Optional local Spark/sklearn smoke; does not certify a managed workspace run."""

import ast
from datetime import date
import os
from pathlib import Path
import sys

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
ROOT = Path(__file__).resolve().parents[1]
NB = ROOT / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0,str(NB))


def sql_definitions():
    names = {"orders_event_identity_pipeline","orders_current_pipeline","live_sales_minute_pipeline"}
    nodes = [node for node in ast.parse((NB / "06B_lakeflow_pipeline_source.py").read_text()).body
             if getattr(node,"name",None) in names]
    for node in nodes:
        node.decorator_list = []
    scope = {}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"<managed-sql>","exec"),scope)
    return scope


def analytics_query(name):
    tree = ast.parse((NB / "02_silver_gold_pipeline.py").read_text())
    for node in ast.walk(tree):
        if isinstance(node,ast.JoinedStr) and name in ast.unparse(node):
            query = eval(compile(ast.Expression(body=node),"<analytics-sql>","eval"),{"CAT":"workspace"})
            if query.startswith("CREATE OR REPLACE VIEW"):
                return (query.replace(f"CREATE OR REPLACE VIEW workspace.retail_gold.{name}",f"CREATE OR REPLACE TEMP VIEW {name}")
                        .replace("workspace.retail_silver.fact_orders","fixture_orders")
                        .replace("workspace.retail_silver.fact_inventory_daily_movement","fixture_inventory")
                        .replace("workspace.retail_silver.dim_products","fixture_products"))
    raise AssertionError(f"No query found: {name}")


def run_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").appName("retail-backlog-fixtures")
             .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","1")
             .config("spark.sql.session.timeZone","UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        scope = sql_definitions()
        scope["spark"] = spark
        spark.sql("""CREATE OR REPLACE TEMP VIEW orders_silver_stream AS
          SELECT * FROM VALUES
          ('a','order1','c1','s1',timestamp'2026-12-01 10:00:00','web',12.0,2.0,1.0,10.0,'Completed','fixture',timestamp'2026-12-01 11:00:00'),
          ('a','order1','c1','s1',timestamp'2026-12-01 10:00:00','web',12.0,2.0,1.0,10.0,'Completed','fixture',timestamp'2026-12-01 11:01:00'),
          ('b','order1','c1','s1',timestamp'2026-12-01 10:02:00','store',22.0,2.0,1.0,20.0,'Completed','fixture',timestamp'2026-12-01 11:02:00'),
          ('c','order2','c2','s1',timestamp'2026-12-01 10:03:00','web',12.0,2.0,1.0,0.0,'Cancelled','fixture',timestamp'2026-12-01 11:00:00')
          AS t(event_id,order_id,customer_id,store_id,event_time,channel,order_total,discount_amount,tax_amount,net_revenue,order_status,source,_pipeline_ingested_at)""")
        scope["orders_event_identity_pipeline"]().createOrReplaceTempView("orders_event_identity_pipeline")
        assert spark.table("orders_event_identity_pipeline").where("payload_count <> 1").count()==0
        scope["orders_current_pipeline"]().createOrReplaceTempView("orders_current_pipeline")
        scope["live_sales_minute_pipeline"]().createOrReplaceTempView("live_sales_minute_pipeline")
        rows = spark.table("live_sales_minute_pipeline").collect()
        assert len(rows)==1 and rows[0].channel=="store" and rows[0].order_count==1 and rows[0].revenue==20
        validation = ast.parse((NB / "07_runtime_validation.py").read_text())
        block = next(node.value for node in ast.walk(validation) if isinstance(node,ast.Assign)
                     and any(isinstance(target,ast.Name) and target.id=="lakeflow_checks" for target in node.targets))
        for name,query in eval(compile(ast.Expression(body=block),"<validation-sql>","eval"),{"CAT":"workspace"}):
            assert spark.sql(query.replace("workspace.retail_realtime.","")).first()[0]==0,name

        spark.createDataFrame([
            ("c1",date(2026,1,10),"Completed",10.0),("c1",date(2026,3,1),"Completed",10.0),
            ("c2",date(2026,1,20),"Completed",20.0),("c3",date(2026,2,10),"Cancelled",0.0),
            ("c4",date(2026,3,5),"Completed",30.0)],
            "customer_id string,order_date date,order_status string,net_revenue double").createOrReplaceTempView("fixture_orders")
        spark.sql(analytics_query("customer_cohort_retention"))
        jan = spark.table("customer_cohort_retention").where("cohort_month=date'2026-01-01'").orderBy("month_index").collect()
        assert [(row.active_customers,row.retention_pct) for row in jan]==[(2,100),(0,0),(1,50)]
        assert all(row.cohort_size==2 for row in jan)

        spark.createDataFrame([
            ("p1","w1",date(2026,1,1),100,0),("p1","w1",date(2026,1,14),-14,14),
            ("p2","w1",date(2026,1,28),50,0),("p3","w1",date(2026,1,1),2,0),
            ("p3","w1",date(2026,1,28),-28,28)],
            "product_id string,warehouse_id string,snapshot_date date,net_quantity long,total_sold long").createOrReplaceTempView("fixture_inventory")
        spark.createDataFrame([("p1","One","A"),("p2","Two","A"),("p3","Three","A")],
            "product_id string,product_name string,category_name string").createOrReplaceTempView("fixture_products")
        spark.sql(analytics_query("inventory_velocity"))
        inventory = {row.product_id:row for row in spark.table("inventory_velocity").collect()}
        assert inventory["p1"].observation_days==28 and inventory["p1"].average_daily_units==.5
        assert inventory["p1"].estimated_days_of_cover==172
        assert inventory["p2"].estimated_days_of_cover is None
        assert inventory["p3"].estimated_days_of_cover==0 and inventory["p3"].replenishment_baseline_units_14d==14
    finally:
        spark.stop()


def run_models():
    import numpy as np
    import pandas as pd
    from sklearn.ensemble import RandomForestClassifier
    from retail_model_diagnostics import fit_sigmoid_calibration, calibration_report, permutation_report

    rng = np.random.default_rng(42)
    frame = pd.DataFrame({"activity":rng.normal(size=900),"noise":rng.normal(size=900)})
    labels = pd.Series((rng.random(900)<1/(1+np.exp(-2*frame.activity))).astype(int))
    model = RandomForestClassifier(n_estimators=20,max_depth=4,random_state=42).fit(frame.iloc[:300],labels.iloc[:300])
    before = model.predict_proba(frame.iloc[:5])
    calibrated,selection = fit_sigmoid_calibration(model,frame.iloc[300:600],labels.iloc[300:600])
    np.testing.assert_allclose(model.predict_proba(frame.iloc[:5]),before)
    probabilities = calibrated.predict_proba(frame.iloc[600:])[:,1]
    report = calibration_report(labels.iloc[600:],probabilities)
    assert report["sample_size"]==300 and 0<=report["brier_score"]<=1
    assert list(calibrated.feature_names_in_)==list(frame.columns)
    explanation = permutation_report(calibrated,frame.iloc[600:],labels.iloc[600:])
    assert len(explanation["features"])==2 and explanation["sample_size"]==300
    assert all(np.isfinite(row["mean"]) and np.isfinite(row["std"]) for row in explanation["features"])
    print("Calibration fixture:",selection)


if __name__ == "__main__":
    run_spark()
    run_models()
    print("Local Spark order-state/cohort/inventory and sklearn calibration/explanation fixtures passed.")
