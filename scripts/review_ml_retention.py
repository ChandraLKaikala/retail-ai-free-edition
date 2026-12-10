"""List expired sample cohorts and old failed model artifacts for owner review."""
import argparse
import re
import time

from databricks.sdk import WorkspaceClient


def review(client, warehouse, catalog):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Expected unquoted catalog identifier")
    ml = catalog+".retail_ml"

    def query(statement):
        service = client.statement_execution
        result = service.execute_statement(warehouse_id=warehouse,statement=statement,wait_timeout="10s")
        deadline = time.monotonic()+90
        while result.status.state.value in {"PENDING","RUNNING"} and time.monotonic()<deadline:
            time.sleep(1)
            result = service.get_statement(result.statement_id)
        if result.status.state.value!="SUCCEEDED":
            raise RuntimeError(f"Retention query {result.statement_id}: {result.status.state.value}")
        # Use bounded aggregates; stop rather than treating a truncated set of protected references as exhaustive.
        if result.manifest.truncated or result.result.next_chunk_index is not None:
            raise RuntimeError("Retention reference inventory exceeds the single-response bound")
        return result.result.data_array or []

    cohorts = query(f"""SELECT s.feature_cutoff,s.model_version,count(*) AS rows_for_review
      FROM {ml}.churn_monitor_sample s JOIN {ml}.model_monitor_history h USING(feature_cutoff,model_version)
      WHERE s.actual IS NOT NULL AND s.observed_through<date_sub(current_date(),365)
      AND h.matured_sample_size>0 GROUP BY s.feature_cutoff,s.model_version ORDER BY s.feature_cutoff""")
    protected = query(f"""SELECT DISTINCT model_run_id FROM (
      SELECT model_run_id FROM {ml}.churn_predictions UNION ALL
      SELECT model_run_id FROM {ml}.model_monitor_history UNION ALL
      SELECT get_json_object(payload,'$.churn_model.run_id') FROM {ml}.verified_releases UNION ALL
      SELECT get_json_object(payload,'$.segmentation_model.run_id') FROM {ml}.verified_releases)
      WHERE model_run_id IS NOT NULL""")
    runs={row[0] for row in protected}
    cutoff_ms=int((time.time()-90*86400)*1000)
    artifacts=[]
    for name in ("churn_model","segmentation_model"):
        for v in client.model_versions.list(f"{ml}.{name}"):
            status = getattr(v.status,"value",v.status)
            if status=="FAILED_REGISTRATION" and v.created_at and v.created_at<cutoff_ms and v.run_id and v.run_id not in runs:
                artifacts.append((name,v.version,v.run_id))
    return cohorts,artifacts


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    parser.add_argument("--catalog",default="workspace")
    args=parser.parse_args()
    cohorts,artifacts=review(WorkspaceClient(),args.warehouse_id,args.catalog)
    print("Mature sample cohorts beyond one year:",cohorts)
    print("Unreferenced failed registrations beyond 90 days requiring review:",artifacts)
