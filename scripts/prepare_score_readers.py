"""Prepare scoring views against the existing catalog before deploying new consumers."""
import argparse
import re
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import PermissionsChange, Privilege

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"RetailAI_EndToEnd_Lakehouse"))
from retail_score_contract import output_queries


def seed_required(sql, source, columns):
    """Nullable legacy fields must be seeded together, never guessed from a partial row."""
    missing = [name + " STRING" for name in ("segment_label", "scoring_run_id") if name not in columns]
    if missing:
        return missing, True
    rows = sql(f"""SELECT count(*), count(DISTINCT customer_id),
        count_if(scoring_run_id IS NULL OR trim(scoring_run_id) = '' OR segment_label IS NULL OR trim(segment_label) = ''),
        count(DISTINCT scoring_run_id) FROM {source}""")
    if len(rows) != 1 or len(rows[0]) != 4 or any(value is None for value in rows[0]):
        raise RuntimeError("Cannot verify legacy score lineage")
    total, customers, incomplete, generations = map(int, rows[0])
    if not total or total != customers or generations > 1:
        raise RuntimeError("Existing scores do not form a consistent generation")
    return missing, incomplete > 0


def validate_seed(sql, source, legacy, columns):
    inconsistent = []
    if "segment_label" in columns:
        inconsistent.append("(p.segment_label IS NOT NULL AND NOT (p.segment_label <=> s.segment_label))")
    if "scoring_run_id" in columns:
        inconsistent.append("(p.scoring_run_id IS NOT NULL AND NOT (p.scoring_run_id <=> "
                            "sha2(concat_ws('|',p.model_run_id,CAST(p.scored_at AS STRING)),256)))")
    existing = "".join(f" OR {condition}" for condition in inconsistent)
    rows = sql(f"""SELECT count(*),count(DISTINCT p.customer_id),
         count_if(p.customer_id IS NULL OR p.cluster IS NULL OR p.model_run_id IS NULL
            OR p.scored_at IS NULL OR s.segment_label IS NULL OR trim(s.segment_label) = ''
            OR NOT (s.segment_id <=> p.cluster) OR NOT (s.model_run_id <=> p.model_run_id)
            {existing}),
         count(DISTINCT p.scored_at), count(DISTINCT p.model_run_id)
         FROM {source} p LEFT JOIN {legacy} s USING(customer_id)""")
    if len(rows) != 1 or len(rows[0]) != 5 or any(value is None for value in rows[0]):
        raise RuntimeError("Incomplete score/segment reconciliation")
    n, unique, bad, times, runs = map(int, rows[0])
    if n == 0 or n != unique or bad or times != 1 or runs != 1:
        raise RuntimeError("Existing scores and segments do not form a consistent generation")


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
        assignments = client.grants.get("table",table).privilege_assignments or []
        return {(g.principal,p.value) for g in assignments for p in (g.privileges or [])}
    before = client.tables.get(source)
    source_acl = acl(source)
    if not before.table_id:
        raise ValueError("Expected an existing UC score table")
    columns = {f.name for f in before.columns}
    missing, needs_seed = seed_required(sql, source, columns)
    if needs_seed:
        validate_seed(sql, source, legacy, columns)
        if missing:
            sql(f"ALTER TABLE {source} ADD COLUMNS ({','.join(missing)})")
        sql(f"""MERGE INTO {source} p USING {legacy} s ON p.customer_id=s.customer_id
         WHEN MATCHED AND (p.scoring_run_id IS NULL OR p.segment_label IS NULL) THEN UPDATE SET
         segment_label=coalesce(p.segment_label,s.segment_label),
         scoring_run_id=coalesce(p.scoring_run_id,sha2(concat_ws('|',p.model_run_id,CAST(p.scored_at AS STRING)),256))""")
        _, still_incomplete = seed_required(sql, source, columns | {"segment_label", "scoring_run_id"})
        if still_incomplete:
            raise RuntimeError("Score lineage remains incomplete after seed")
    for name,query in output_queries(source).items():
        schema = "retail_ml" if name in {"customer_segments","anomaly_scores"} else "retail_monitoring" if name=="anomaly_events" else "retail_gold"
        prefix = f"{catalog}.{schema}."
        new = prefix+"active_"+name
        sql(f"CREATE VIEW IF NOT EXISTS {new} AS {query}")
        actual = client.tables.get(new)
        if " ".join(actual.view_definition.lower().split()) != " ".join(query.lower().split()):
            raise RuntimeError("Existing view definition differs: "+new)
        grants = client.grants.get("table",prefix+name).privilege_assignments or []
        original_acl = acl(prefix+name)
        initial_acl = acl(new)
        expected_select = {(principal,permission) for principal,permission in original_acl if permission=="SELECT"}
        if initial_acl - expected_select:
            raise RuntimeError("Existing view has unrecognized grants: "+new)
        approved = [PermissionsChange(principal=g.principal, add=[Privilege.SELECT]) for g in grants if Privilege.SELECT in (g.privileges or [])]
        if approved:
            client.grants.update("table",new,changes=approved)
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
