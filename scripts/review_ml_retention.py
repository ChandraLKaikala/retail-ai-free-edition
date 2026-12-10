"""List expired sample cohorts and old failed model artifacts for owner review."""
import argparse
import re
import time

def read_inventory(service, warehouse, statement, *, clock=time.monotonic, pause=time.sleep):
    """No partial result may be used as evidence that an artifact is unreferenced."""
    deadline = clock() + 90
    result = service.execute_statement(warehouse_id=warehouse, statement=statement, wait_timeout="10s")
    pending = {"PENDING", "RUNNING"}
    statement_id = result.statement_id
    state = getattr(result.status.state, "value", result.status.state)
    try:
        while state in pending:
            if clock() >= deadline:
                raise TimeoutError("Retention inventory exceeded its polling budget")
            pause(min(1, max(0, deadline-clock())))
            if clock() >= deadline:
                raise TimeoutError("Retention inventory exceeded its polling budget")
            result = service.get_statement(statement_id)
            state = getattr(result.status.state, "value", result.status.state)
        if state != "SUCCEEDED":
            raise RuntimeError("Retention query did not succeed")
        if (result.manifest is None or result.result is None
                or result.manifest.truncated or result.result.next_chunk_index is not None):
            raise RuntimeError("Retention reference inventory is incomplete")
        rows = result.result.data_array or []
        if result.manifest.total_row_count != len(rows):
            raise RuntimeError("Retention reference inventory is incomplete")
        return rows
    except Exception:
        if state in pending and statement_id:
            try:
                service.cancel_execution(statement_id)
            except Exception:
                pass
        raise


def review(client, warehouse, catalog):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Expected unquoted catalog identifier")
    ml = catalog+".retail_ml"

    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", warehouse):
        raise ValueError("Expected existing warehouse identifier")

    def query(statement):
        return read_inventory(client.statement_execution, warehouse, statement)

    cohorts = query(f"""SELECT s.feature_cutoff,s.model_version,count(*) AS rows_for_review
      FROM {ml}.churn_monitor_sample s
      WHERE s.actual IS NOT NULL AND s.observed_through<date_sub(current_date(),365)
      AND EXISTS (SELECT 1 FROM {ml}.model_monitor_history h
        WHERE h.feature_cutoff=s.feature_cutoff AND h.model_version=s.model_version
        AND h.matured_sample_size>0)
      GROUP BY s.feature_cutoff,s.model_version ORDER BY s.feature_cutoff""")
    protected = query(f"""SELECT DISTINCT model_run_id FROM (
      SELECT model_run_id FROM {ml}.churn_predictions UNION ALL
      SELECT model_run_id FROM {ml}.model_monitor_history UNION ALL
      SELECT model_run_id FROM {ml}.scoring_feature_profiles UNION ALL
      SELECT get_json_object(payload,'$.churn_model.run_id') FROM {ml}.verified_releases UNION ALL
      SELECT get_json_object(payload,'$.segmentation_model.run_id') FROM {ml}.verified_releases)
      WHERE model_run_id IS NOT NULL""")
    runs={row[0] for row in protected}
    cutoff_ms=int((time.time()-90*86400)*1000)
    artifacts=[]
    for name in ("churn_model","segmentation_model"):
        for index, v in enumerate(client.model_versions.list(f"{ml}.{name}")):
            if index >= 500:
                raise RuntimeError("Registry retention inventory exceeds 500 versions; no candidates returned")
            status = getattr(v.status,"value",v.status)
            if status=="FAILED_REGISTRATION" and v.created_at and v.created_at<cutoff_ms and v.run_id and v.run_id not in runs:
                artifacts.append((name,v.version,v.run_id))
    return cohorts,artifacts


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    parser.add_argument("--catalog",default="workspace")
    args=parser.parse_args()
    from databricks.sdk import WorkspaceClient
    cohorts,artifacts=review(WorkspaceClient(),args.warehouse_id,args.catalog)
    print("Mature sample cohorts beyond one year:",cohorts)
    print("Unreferenced failed registrations beyond 90 days requiring review:",artifacts)
