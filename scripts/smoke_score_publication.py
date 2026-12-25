"""Inject failed commits on fresh two-row Delta fixtures; remove only those fixtures."""
import argparse
import re
import time
import uuid
from pathlib import Path
import sys
from warehouse_inline_rows import checked_inline_rows

from databricks.sdk import WorkspaceClient
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"RetailAI_EndToEnd_Lakehouse"))
from retail_score_contract import output_queries

class UncertainStatement(RuntimeError):
    """A submitted statement might still be running."""


def execute_smoke_statement(api, warehouse, query, expected="SUCCEEDED",
                            *, clock=time.monotonic, pause=time.sleep):
    deadline = clock() + 120
    pending = {"PENDING", "RUNNING"}
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    statement_id = None
    state = None
    try:
        result = api.execute_statement(statement=query, warehouse_id=warehouse, wait_timeout="10s")
        statement_id = result.statement_id
        if not isinstance(statement_id, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", statement_id):
            raise RuntimeError("Invalid SQL statement identity")
        while True:
            status = result.status
            reported = getattr(status.state, "value", status.state)
            if reported not in pending | terminal or result.statement_id != statement_id:
                raise RuntimeError("Invalid statement state or identity")
            state = reported
            if state in terminal:
                break
            if clock() >= deadline:
                raise TimeoutError("Smoke statement polling budget expired")
            pause(min(1, max(0, deadline-clock())))
            if clock() >= deadline:
                raise TimeoutError("Smoke statement polling budget expired")
            result = api.get_statement(statement_id)
    except Exception:
        if state not in terminal:
            if isinstance(statement_id, str) and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", statement_id):
                try:
                    api.cancel_execution(statement_id)
                except Exception:
                    pass
            raise UncertainStatement("Smoke statement completion is uncertain; preserve its fixtures.") from None
        raise
    if state != expected:
        raise RuntimeError(f"Unexpected terminal smoke statement status: {state}")
    if clock() >= deadline:
        raise TimeoutError("Smoke statement exceeded its budget")
    if expected == "FAILED":
        error = getattr(result.status, "error", None)
        message = getattr(error, "message", "") or ""
        # A parser or permissions error may merely echo the failing SQL text.
        if not re.fullmatch(r"(?:\[USER_RAISED_EXCEPTION\]\s+)?injected score failure"
                            r"(?:\s+SQLSTATE:\s+P0001)?", message.strip()):
            raise RuntimeError("Smoke test failed for a reason other than the injected failure.")
    return checked_inline_rows(result, "Smoke statement returned incomplete readback")


def check(client, warehouse):
    if not isinstance(warehouse, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", warehouse):
        raise ValueError("Expected an existing SQL warehouse identifier")
    suffix = uuid.uuid4().hex
    active = f"workspace.retail_ml.score_smoke_{suffix}_active"
    staged = f"workspace.retail_ml.score_smoke_{suffix}_stage"
    created = {}
    uncertain = False

    def verify_identity(table):
        nonlocal uncertain
        try:
            identity = client.tables.get(table).table_id
            if not isinstance(identity, str) or not identity.strip() or created.get(table, identity) != identity:
                raise RuntimeError("Smoke fixture identity changed or is unavailable")
            created[table] = identity
        except Exception:
            uncertain = True
            raise

    def verify_fixtures():
        for table in created:
            verify_identity(table)

    def sql(query, expected="SUCCEEDED"):
        nonlocal uncertain
        try:
            return execute_smoke_statement(client.statement_execution, warehouse, query, expected)
        except UncertainStatement:
            uncertain = True
            raise

    rows = """SELECT concat('C',id) customer_id,0.6 AS churn_probability,1 churn_predicted,
       0 cluster,'Demo' segment_label,'1' segmentation_version,'demo' model_run_id,
       current_timestamp() scored_at,'old' scoring_run_id,0.1 anomaly_score_raw,1 is_anomaly
       FROM range(2)"""
    try:
        sql(f"CREATE TABLE {active} USING DELTA AS {rows}")
        verify_identity(active)
        versions = sql(f"DESCRIBE HISTORY {active} LIMIT 1")
        if len(versions) != 1 or not versions[0] or not re.fullmatch(r"0|[1-9][0-9]{0,18}", str(versions[0][0])):
            raise RuntimeError("Smoke fixture did not return one valid Delta version")
        version = int(versions[0][0])
        sql(f"CREATE TABLE {staged} USING DELTA AS SELECT * EXCEPT(scoring_run_id),'new' scoring_run_id FROM {active}")
        verify_identity(staged)
        cols="* EXCEPT(scoring_run_id)"
        verify_fixtures()
        sql(f"INSERT OVERWRITE TABLE {active} BY NAME SELECT {cols}, IF(customer_id='C1',raise_error('injected score failure'),scoring_run_id) scoring_run_id FROM {staged}","FAILED")
        if sql(f"SELECT scoring_run_id, count(*) FROM {active} GROUP BY scoring_run_id") != [["old", "2"]]:
            raise RuntimeError("Failed overwrite did not preserve the prior score run")
        verify_fixtures()
        sql(f"INSERT OVERWRITE TABLE {active} BY NAME SELECT * FROM {staged}")
        for name, view in output_queries(active).items():
            expected_rows = "1" if name in {"anomaly_summary", "anomaly_kpi"} else "2"
            if sql(f"SELECT scoring_run_id, count(*) FROM ({view}) GROUP BY scoring_run_id") != [["new", expected_rows]]:
                raise RuntimeError("Published projection does not match the new score run and row count")
        if sql(f"SELECT scoring_run_id, count(*) FROM {active} VERSION AS OF {version} GROUP BY scoring_run_id") != [["old", "2"]]:
            raise RuntimeError("Pinned score reader did not preserve the prior run")
        verify_fixtures()
        print("Failed Delta overwrite preserved old scores. All five new projections agree after commit. Pinned reader retained old generation.")
    finally:
        if uncertain:
            print(f"SQL completion or fixture identity uncertain. Review fixture ownership and statement state before cleanup: {active}, {staged}")
        else:
            for owned_table in reversed(created):
                verify_identity(owned_table)
                sql(f"DROP TABLE {owned_table}")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    check(WorkspaceClient(),parser.parse_args().warehouse_id)
