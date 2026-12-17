"""Offline interactive reader guards; no SQL warehouse required."""
import ast
import re
import runpy
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock
import pytest

ROOT=Path(__file__).resolve().parents[1]
NB=ROOT/"RetailAI_EndToEnd_Lakehouse"

def load(name, spark):
    tree=ast.parse((NB/"AGENT_CHAT.py").read_text(encoding="utf-8"))
    node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
    scope=dict(spark=spark,CAT="workspace",re=re)
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<reader>","exec"),scope)
    return scope[name]

@pytest.mark.parametrize("name",["get_inventory_risk","get_high_churn_customers","get_anomaly_details","get_realtime_status"])
def test_limits_are_validated_before_sql(name):
    spark=Mock()
    fn=load(name,spark)
    for value in (True,0,101,"10","1; SELECT 1"):
        with pytest.raises(ValueError):
            fn(value)
    spark.sql.assert_not_called()
    spark.catalog.tableExists.assert_not_called()

def test_knowledge_input_and_limit():
    spark=Mock()
    fn=load("search_knowledge",spark)
    for query,limit in ((None,5),("x"*2001,5),("policy",True),("policy",21)):
        with pytest.raises(ValueError):
            fn(query,limit)
    spark.table.assert_not_called()

def test_customer_id_rejected_before_read():
    spark=Mock()
    fn=load("get_customer_360",spark)
    for value in (None,"C0000042 OR 1=1","c0000042"):
        with pytest.raises(ValueError):
            fn(value)
    spark.table.assert_not_called()

def test_ambiguous_kpi_and_quality_fail_closed():
    spark=Mock()
    spark.sql.return_value.collect.return_value=[NS(severity="error"),NS(severity="error")]
    for name in ("get_executive_kpi","get_data_quality_results"):
        with pytest.raises(RuntimeError,match="Ambiguous"):
            load(name,spark)()

def test_realtime_permission_error_not_empty_data():
    spark=Mock()
    spark.catalog.tableExists.return_value=True
    spark.sql.side_effect=PermissionError("unavailable")
    with pytest.raises(RuntimeError,match="Cannot establish"):
        load("get_realtime_status",spark)()
    assert spark.sql.call_count==1

def test_empty_or_mismatched_model_scores():
    spark=Mock()
    spark.sql.return_value.collect.side_effect=[[NS(total=0,high_risk=None,avg_prob=None)]]
    with pytest.raises(RuntimeError,match="No complete"):
        load("get_ml_model_summary",spark)()
    spark.sql.return_value.collect.side_effect=[[NS(total=10,high_risk=1,avg_prob=20)],[NS(segment_label="A",n=9)]]
    with pytest.raises(RuntimeError,match="Segmentation"):
        load("get_ml_model_summary",spark)()

def test_score_source_and_scenario_date():
    output=runpy.run_path(str(NB/"retail_score_contract.py"))["output_queries"]
    for source in ("bad; SELECT 1","a.b.c.d",""):
        with pytest.raises(ValueError):
            output(source)
    assert len(output("workspace.retail_ml.churn_predictions"))==5
    guard=runpy.run_path(str(NB/"retail_demo_scenarios.py"))["require_isolated_scenario"]
    for day in ("2026-02-30","20261210","0001-01-01",True):
        with pytest.raises(ValueError):
            guard("retail_demo_test",day,False)
    guard("retail_demo_test","2026-12-10",False)


@pytest.mark.parametrize("options,expected", [
    ({}, None), ({"level":"Low"}, "Low"), ({"level":"Critical"}, "Critical"),
    ({"out_of_stock":True}, "Out of Stock"),
])
def test_inventory_reader_binds_only_the_selected_band(options, expected):
    import sqlite3
    spark = Mock()
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE inventory(product_name,warehouse_id,current_stock,stock_status,product_id)")
        db.executemany("INSERT INTO inventory VALUES ('Synthetic','W1',?,?,1)",
                       [(0,"Out of Stock"),(3,"Critical"),(13,"Low"),(100,"Normal")])
        def sql(statement, args):
            query = statement.replace("workspace.retail_gold.inventory_health", "inventory")
            rows = [NS(product_name=p,warehouse_id=w,current_stock=n,stock_status=s)
                    for p,w,n,s in db.execute(query,args)]
            return NS(collect=lambda: rows)
        spark.sql.side_effect = sql
        result = load("get_inventory_risk", spark)(**options)
        assert result.count("Synthetic") == (1 if expected else 3)
        assert "Normal" not in result
        if expected:
            assert f"**{expected}**" in result
