"""Prepare scoring views against the existing catalog before deploying new consumers."""
import argparse
import re
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import PermissionsChange, Privilege, SecurableType

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"RetailAI_EndToEnd_Lakehouse"))
from retail_score_contract import output_queries


def prepare(client, warehouse, catalog):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Expected catalog identifier")
    def sql(statement):
        service = client.statement_execution
        run = service.execute_statement(warehouse_id=warehouse,statement=statement,wait_timeout="10s")
        deadline = time.monotonic()+180
        while run.status.state.value in {"PENDING","RUNNING"} and time.monotonic()<deadline:
            time.sleep(2)
            run = service.get_statement(run.statement_id)
        if run.status.state.value!="SUCCEEDED":
            raise RuntimeError(f"Statement {run.statement_id}: {run.status.state.value}")
        return run.result.data_array or []

    source = catalog+".retail_ml.churn_predictions"
    legacy = catalog+".retail_ml.customer_segments"
    def acl(table):
        assignments = client.grants.get(SecurableType.TABLE,table).privilege_assignments or []
        return {(g.principal,p.value) for g in assignments for p in (g.privileges or [])}
    before = client.tables.get(source)
    source_acl = acl(source)
    if not before.table_id:
        raise ValueError("Expected an existing UC score table")
    missing = [c+" STRING" for c in ("segment_label","scoring_run_id") if c not in {f.name for f in before.columns}]
    # Check old projections can be reconciled before touching their source.
    needs_seed = bool(missing) or int(sql(f"SELECT count_if(scoring_run_id IS NULL) FROM {source}")[0][0])>0
    if needs_seed:
        data = sql(f"""SELECT count(*),count(DISTINCT p.customer_id),count_if(s.segment_label IS NULL
         OR s.segment_id<>p.cluster OR s.model_run_id<>p.model_run_id),count(DISTINCT p.scored_at)
         FROM {source} p LEFT JOIN {legacy} s USING(customer_id)""")[0]
        n,unique,bad,times = map(int,data)
        if n==0 or n!=unique or bad or times!=1:
            raise RuntimeError("Existing scores and segments do not form a consistent generation")
        if missing:
            sql(f"ALTER TABLE {source} ADD COLUMNS ({','.join(missing)})")
        sql(f"""MERGE INTO {source} p USING {legacy} s ON p.customer_id=s.customer_id
         WHEN MATCHED AND p.scoring_run_id IS NULL THEN UPDATE SET segment_label=s.segment_label,
         scoring_run_id=sha2(concat_ws('|',p.model_run_id,CAST(p.scored_at AS STRING)),256)""")
    for name,query in output_queries(source).items():
        schema = "retail_ml" if name in {"customer_segments","anomaly_scores"} else "retail_monitoring" if name=="anomaly_events" else "retail_gold"
        prefix = f"{catalog}.{schema}."
        new = prefix+"active_"+name
        sql(f"CREATE VIEW IF NOT EXISTS {new} AS {query}")
        actual = client.tables.get(new)
        if " ".join(actual.view_definition.lower().split()) != " ".join(query.lower().split()):
            raise RuntimeError("Existing view definition differs: "+new)
        grants = client.grants.get(SecurableType.TABLE,prefix+name).privilege_assignments or []
        original_acl = acl(prefix+name)
        initial_acl = acl(new)
        expected_select = {(principal,permission) for principal,permission in original_acl if permission=="SELECT"}
        if initial_acl - expected_select:
            raise RuntimeError("Existing view has unrecognized grants: "+new)
        approved = [PermissionsChange(principal=g.principal, add=[Privilege.SELECT]) for g in grants if Privilege.SELECT in (g.privileges or [])]
        if approved:
            client.grants.update(SecurableType.TABLE,new,changes=approved)
        if acl(new)!=expected_select or acl(prefix+name)!=original_acl:
            raise RuntimeError("Reader permission verification failed: "+new)
    after = client.tables.get(source)
    if before.table_id!=after.table_id or acl(source)!=source_acl:
        raise RuntimeError("Unexpected change in canonical table identity")
    print("Prepared five projections. Canonical table identity and original objects preserved.")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    parser.add_argument("--catalog",default="workspace")
    args=parser.parse_args()
    prepare(WorkspaceClient(),args.warehouse_id,args.catalog)
