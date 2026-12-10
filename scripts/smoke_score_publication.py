"""Inject failed commits on fresh two-row Delta fixtures; remove only those fixtures."""
import argparse
import time
import uuid
from pathlib import Path
import sys

from databricks.sdk import WorkspaceClient
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"RetailAI_EndToEnd_Lakehouse"))
from retail_score_contract import output_queries

def check(client, warehouse):
    suffix = uuid.uuid4().hex
    active = f"workspace.retail_ml.score_smoke_{suffix}_active"
    staged = f"workspace.retail_ml.score_smoke_{suffix}_stage"
    created = []
    def sql(query, expected="SUCCEEDED"):
        api = client.statement_execution
        r = api.execute_statement(statement=query,warehouse_id=warehouse,wait_timeout="10s")
        deadline = time.monotonic()+120
        while r.status.state.value in ("PENDING","RUNNING") and time.monotonic()<deadline:
            time.sleep(1)
            r=api.get_statement(r.statement_id)
        if r.status.state.value!=expected:
            raise RuntimeError(f"Unexpected statement {r.statement_id} status {r.status.state.value}")
        return r.result.data_array if r.result else []

    rows = """SELECT concat('C',id) customer_id,0.6 AS churn_probability,1 churn_predicted,
       0 cluster,'Demo' segment_label,'1' segmentation_version,'demo' model_run_id,
       current_timestamp() scored_at,'old' scoring_run_id,0.1 anomaly_score_raw,1 is_anomaly
       FROM range(2)"""
    try:
        sql(f"CREATE TABLE {active} USING DELTA AS {rows}")
        created.append(active)
        version=sql(f"DESCRIBE HISTORY {active} LIMIT 1")[0][0]
        sql(f"CREATE TABLE {staged} USING DELTA AS SELECT * EXCEPT(scoring_run_id),'new' scoring_run_id FROM {active}")
        created.append(staged)
        cols="* EXCEPT(scoring_run_id)"
        sql(f"INSERT OVERWRITE TABLE {active} BY NAME SELECT {cols}, IF(customer_id='C1',raise_error('injected score failure'),scoring_run_id) scoring_run_id FROM {staged}","FAILED")
        assert sql(f"SELECT DISTINCT scoring_run_id FROM {active}")==[["old"]]
        sql(f"INSERT OVERWRITE TABLE {active} BY NAME SELECT * FROM {staged}")
        for view in output_queries(active).values():
            assert sql(f"SELECT DISTINCT scoring_run_id FROM ({view})")==[["new"]]
        assert sql(f"SELECT DISTINCT scoring_run_id FROM {active} VERSION AS OF {int(version)}")==[["old"]]
        print("Failed Delta overwrite preserved old scores. All five new projections agree after commit. Pinned reader retained old generation.")
    finally:
        for owned_table in reversed(created):
            sql(f"DROP TABLE {owned_table}")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    check(WorkspaceClient(),parser.parse_args().warehouse_id)
