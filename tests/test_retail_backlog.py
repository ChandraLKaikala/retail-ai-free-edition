"""Regression fixtures for order state, factual answers and multi-day evidence."""

import ast
import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import runpy
import sqlite3
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
NB = ROOT / "RetailAI_EndToEnd_Lakehouse"


def definitions(file, names, scope=None):
    nodes = [node for node in ast.parse((NB / file).read_text()).body if getattr(node,"name",None) in names]
    for node in nodes:
        node.decorator_list = []
    result = dict(scope or {})
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(file),"exec"),result)
    return result


def managed_database():
    db = sqlite3.connect(":memory:")
    db.create_function("to_json",1,lambda value:value)
    db.create_function("named_struct",-1,lambda *values:json.dumps(dict(zip(values[::2],values[1::2])),sort_keys=True))
    db.create_function("date_trunc",2,lambda unit,value:value[:16] + ":00")
    db.execute("""CREATE TABLE orders_silver_stream (
      event_id,order_id,customer_id,store_id,event_time,channel,order_total,
      discount_amount,tax_amount,net_revenue,order_status,source,_pipeline_ingested_at)""")
    functions = definitions("06B_lakeflow_pipeline_source.py",
        {"orders_event_identity_pipeline","orders_current_pipeline","live_sales_minute_pipeline"},
        {"spark":SimpleNamespace(sql=lambda sql:sql)})
    for name in ("orders_event_identity_pipeline","orders_current_pipeline"):
        db.execute(f"CREATE VIEW {name} AS " + functions[name]())
    return db,functions["live_sales_minute_pipeline"]()


def event(event_id, *, order="order1", time="2026-12-01 10:00:00", channel="web", status="Completed", total=12):
    return (event_id,order,"customer1","store1",time,channel,total,2,1,total-2,status,"fixture","2026-12-01 12:00:00")


def insert(db, *events):
    db.executemany("INSERT INTO orders_silver_stream VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",events)


def test_managed_latest_order_state_replay_lateness_tie_and_cancellation():
    db,query = managed_database()
    with db:
        insert(db,event("a"),event("a"))
        assert db.execute(query).fetchone()[2:7] == (1,1,12.0,2.0,10.0)
        insert(db,event("c",time="2026-12-01 10:02:00",channel="mobile",total=22))
        insert(db,event("b",time="2026-12-01 10:01:00",channel="store",total=99))
        rows = db.execute(query).fetchall()
        assert len(rows)==1 and rows[0][1]=="mobile" and rows[0][6]==20
        # At an equal timestamp the lexically greater event ID is canonical,
        # independent of ingestion order and microbatch boundaries.
        insert(db,event("z",time="2026-12-01 10:02:00",channel="store",total=32))
        assert db.execute(query).fetchone()[1:3] == ("store",1)
        insert(db,event("cancel",time="2026-12-01 10:03:00",status="Cancelled"))
        assert db.execute(query).fetchall()==[]
        insert(db,event("stale",time="2026-12-01 10:01:00"))
        assert db.execute(query).fetchall()==[]
        assert db.execute("SELECT count(*) FROM orders_current_pipeline").fetchone()[0]==1
    db.close()


def test_managed_conflicting_event_identity_is_detected_and_not_served():
    db,query = managed_database()
    with db:
        insert(db,event("same"),event("same",total=200))
        assert db.execute("SELECT payload_count FROM orders_event_identity_pipeline").fetchone()[0]==2
        assert db.execute(query).fetchall()==[]
    source = (NB / "06B_lakeflow_pipeline_source.py").read_text()
    assert '@dp.expect_or_fail("immutable_event_payload", "payload_count = 1")' in source
    db.close()


def analytics_scope():
    return definitions("05_genai_agent.py",{"AnalyticsAgent","evaluate_numeric_answer"},
                       {"re":re,"TOOLS":{"metric":SimpleNamespace(get=lambda metric:{"status":"OK","metric":metric,"value":12.5})}})


def test_agent_answers_requested_metric_and_declines_unimplemented_detail():
    scope = analytics_scope()
    agent = scope["AnalyticsAgent"]()
    cases = {"What's the average order value?":"avg_order_value",
             "How many orders were cancelled?":"cancelled_orders",
             "How many non-cancelled orders do we have?":"total_orders",
             "How many orders were not cancelled?":"total_orders",
             "What is the churn rate?":"predicted_churn_rate",
             "how much money did we make":"total_revenue"}
    for query,metric in cases.items():
        answer = agent.handle(query)
        assert answer["status"]=="SUCCESS" and answer["metric"]==metric
        assert scope["evaluate_numeric_answer"](answer,metric,12.5)
        assert not scope["evaluate_numeric_answer"](answer,metric,17)
        assert not scope["evaluate_numeric_answer"]({**answer,"response":"invented total 100"},metric,12.5)
    for query in ("revenue by channel","Show me top products by sales","Which customers are at high churn risk?","Who are our VIP customers?",
                  "What revenue did we make yesterday?","What is revenue for customer C123?",
                  "What is revenue for the web channel?","What is revenue in the Midwest?",
                  "What is revenue last month?","How many orders were cancelled yesterday?",
                  "How many non-cancelled orders do we have in Europe?","What is the churn rate by region?",
                  "total revenue 昨天"):
        answer = agent.handle(query)
        assert answer["status"]=="UNSUPPORTED"
        assert scope["evaluate_numeric_answer"](answer,None,None)


def test_factual_oracle_detects_wrong_tool_sql_and_excludes_refusals():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""
      CREATE TABLE agent_fact_orders(net_revenue REAL,order_status TEXT);
      INSERT INTO agent_fact_orders VALUES (10,'Completed'),(30,'Completed'),(0,'Cancelled');
      CREATE TABLE agent_dim_customers(status TEXT,is_current BOOLEAN);
      INSERT INTO agent_dim_customers VALUES ('Active',true),('Inactive',true);
      CREATE TABLE pinned_churn_predictions(churn_predicted INTEGER);
      INSERT INTO pinned_churn_predictions VALUES (1),(0);
    """)
    class Record(dict):
        def asDict(self):
            return dict(self)
    def sql(query):
        row = db.execute(query).fetchone()
        return SimpleNamespace(first=lambda:Record(row) if row is not None else None)
    names = {"AnalyticsAgent","MetricTool","evaluate_numeric_answer","evaluate_answer"}
    values = {"EVALUATION_METRICS","ANALYTICS_ORACLE_SQL","ANALYTICS_ORACLE"}
    nodes = [node for node in ast.parse((NB / "05_genai_agent.py").read_text()).body
             if getattr(node,"name",None) in names or isinstance(node,ast.Assign)
             and any(isinstance(target,ast.Name) and target.id in values for target in node.targets)]
    scope = {"spark":SimpleNamespace(sql=sql),"re":re,"CAT":"workspace"}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"<independent-agent-oracle>","exec"),scope)
    scope["TOOLS"] = {"metric":scope["MetricTool"]()}
    agent = scope["AnalyticsAgent"]()
    question = "What's the average order value?"
    actual = {**agent.handle(question),"tool":"analytics"}
    assert actual["metric_value"]==20
    assert scope["evaluate_answer"](question,actual)==(True,True,"source_numeric")
    # Introduce the exact prior failure: tool AOV query returns an order count.
    # The independent source oracle remains 20 and rejects the answer of 2.
    scope["MetricTool"].METRICS["avg_order_value"] = "SELECT COUNT(*) AS val FROM agent_fact_orders WHERE order_status <> 'Cancelled'"
    wrong = {**agent.handle(question),"tool":"analytics"}
    assert wrong["metric_value"]==2
    assert scope["ANALYTICS_ORACLE"]["avg_order_value"]==20
    assert scope["evaluate_answer"](question,wrong)==(False,False,"source_numeric")
    scope["MetricTool"].METRICS["total_revenue"] = "SELECT 999.0 AS val"
    wrong = {**agent.handle("What is total revenue?"),"tool":"analytics"}
    assert scope["evaluate_answer"]("What is total revenue?",wrong)==(False,False,"source_numeric")
    refusal = {**agent.handle("revenue by channel"),"tool":"analytics"}
    assert scope["evaluate_answer"]("revenue by channel",refusal)==(True,None,"unsupported_request")
    db.close()


def test_agent_log_ids_are_unique_across_invocations_and_join_evaluations():
    tree = ast.parse((NB / "05_genai_agent.py").read_text())
    loop = next(node for node in tree.body if isinstance(node,ast.For) and "interaction_id =" in ast.unparse(node))
    interactions = []
    for run in ("a"*32,"b"*32):
        scope = {"RUN_ID":run,"TEST_CASES":[("analytics","revenue","analytics")],
                 "orchestrator":SimpleNamespace(handle=lambda q:{"tool":"analytics","response":"fixture","agent":"analytics_agent","status":"SUCCESS","latency_ms":1,"timestamp":datetime(2026,12,1)}),
                 "evaluate_answer":lambda *args:(True,True,"source_numeric"),
                 "interaction_rows":[],"evaluation_rows":[]}
        exec(compile(ast.Module(body=[loop],type_ignores=[]),"<evaluation>","exec"),scope)
        interaction = scope["interaction_rows"][0]
        evaluation = scope["evaluation_rows"][0]
        assert evaluation[9]==run and evaluation[10]==interaction[0]
        assert interaction[1]==f"evaluation:{run}"
        interactions.append(interaction[0])
    assert len(set(interactions))==2


def receipt_fixture():
    commit = "a"*40
    model = {"version":"5","run_id":"d"*32,"status":"READY","sha256":"e"*64}
    runs = []
    for index in range(3):
        runs.append({"source_commit":commit,"run_id":str(100+index),"scoring_run_id":f"{index+1:032x}",
                     "finished_at":f"2026-12-{7+index:02d}T12:00:00Z","status":"SUCCEEDED",
                     "runtime_checks_passed":True,"fallback_reason":None,"feature_cutoff":f"2026-12-{6+index:02d}",
                     "release_week":"2026-12-07","scored_customers":100,"distinct_customers":100,
                     "expected_customers":100,"invalid_predictions":0,"mode":"inference",
                     "models":{"churn_model":copy.deepcopy(model),"segmentation_model":copy.deepcopy(model),"anomaly_run_id":"d"*32},
                     "registry_before":{"churn_model":["5"],"segmentation_model":["5"]},
                     "registry_after":{"churn_model":["5"],"segmentation_model":["5"]}})
    return {"schema_version":1,"repository":"ChandraLKaikala/retail-ai-free-edition","source_commit":commit,"runs":runs}


ACCEPTANCE = runpy.run_path(str(ROOT / "scripts/check_model_release_acceptance.py"))


def validate(evidence):
    return ACCEPTANCE["validate_evidence"](evidence,"a"*40,now=datetime(2026,12,10,tzinfo=timezone.utc))


def test_model_acceptance_requires_real_distinct_days_same_release_and_exact_commit():
    evidence = receipt_fixture()
    assert validate(evidence)["observed_days"]==3
    mutations = [
        lambda e:e["runs"][1].update(finished_at=e["runs"][0]["finished_at"]),
        lambda e:e["runs"][1].update(source_commit="b"*40),
        lambda e:e["runs"][1].update(feature_cutoff=e["runs"][0]["feature_cutoff"]),
        lambda e:e["runs"][1].update(fallback_reason="registration_failed"),
        lambda e:e["runs"][1]["registry_after"]["churn_model"].append("6"),
        lambda e:e["runs"][1]["models"]["churn_model"].update(sha256="f"*64),
        lambda e:e["runs"][1].update(scored_customers=99),
        lambda e:e["runs"][1].update(runtime_checks_passed=False),
        lambda e:e["runs"][1].update(finished_at="2026-12-11T12:00:00Z"),
        lambda e:e["runs"][1].update(run_id=e["runs"][0]["run_id"]),
    ]
    for mutate in mutations:
        broken = copy.deepcopy(evidence)
        mutate(broken)
        with pytest.raises(ValueError):
            validate(broken)


def test_acceptance_rejects_duplicate_keys_and_nonfinite_json(tmp_path):
    for raw in ('{"runs":[],"runs":[]}', '{"probability":NaN}'):
        path = tmp_path / "evidence.json"
        path.write_text(raw)
        with pytest.raises(ValueError):
            ACCEPTANCE["load_evidence"](path)


def test_calibration_bins_include_boundary_probabilities_and_reject_invalid_samples():
    report = runpy.run_path(str(NB / "retail_model_diagnostics.py"))["calibration_report"]
    result = report([0,1,0,1],[0,.5,.5,1],bins=2)
    assert result["brier_score"]==.125
    assert result["brier_skill"]==.5
    assert sum(row["count"] for row in result["reliability_bins"])==4
    assert result["expected_calibration_error"]==0
    for labels,probabilities in (([],[]),([0],[float("nan")]),([1],[1.1]),([2],[.5]),([0,1],[.5])):
        with pytest.raises(ValueError):
            report(labels,probabilities)
