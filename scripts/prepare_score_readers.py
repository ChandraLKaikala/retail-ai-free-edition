"""Prepare scoring views against the existing catalog before deploying new consumers."""
import argparse
import re
import sys
import time
from pathlib import Path
from warehouse_inline_rows import checked_inline_rows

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
        count(DISTINCT CASE WHEN trim(scoring_run_id) <> '' THEN scoring_run_id END) FROM {source}""")
    if len(rows) != 1 or len(rows[0]) != 4 or any(value is None for value in rows[0]):
        raise RuntimeError("Cannot verify legacy score lineage")
    if any(type(value) not in (int, str) or not re.fullmatch(r"0|[1-9][0-9]{0,18}", str(value))
           or int(value) > 2**63 - 1 for value in rows[0]):
        raise RuntimeError("Cannot verify legacy score lineage counts")
    total, customers, incomplete, generations = map(int, rows[0])
    if (not total or total != customers or not 0 <= incomplete <= total
            or generations > 1 or (incomplete == 0 and generations != 1)):
        raise RuntimeError("Existing scores do not form a consistent generation")
    return missing, incomplete > 0


def validate_seed(sql, source, legacy, columns):
    inconsistent = []
    if "segment_label" in columns:
        inconsistent.append("(nullif(trim(p.segment_label), '') IS NOT NULL AND NOT (p.segment_label <=> s.segment_label))")
    if "scoring_run_id" in columns:
        inconsistent.append("(nullif(trim(p.scoring_run_id), '') IS NOT NULL AND NOT (p.scoring_run_id <=> "
                            "sha2(concat_ws('|',p.model_run_id,CAST(p.scored_at AS STRING)),256)))")
    existing = "".join(f" OR {condition}" for condition in inconsistent)
    rows = sql(f"""SELECT count(*),count(DISTINCT p.customer_id),
         count_if(p.customer_id IS NULL OR trim(p.customer_id) = '' OR p.customer_id <> trim(p.customer_id)
            OR p.cluster IS NULL OR p.model_run_id IS NULL OR trim(p.model_run_id) = ''
            OR p.model_run_id <> trim(p.model_run_id) OR p.scored_at IS NULL
            OR NOT (s.scored_at <=> p.scored_at)
            OR s.segment_label IS NULL OR trim(s.segment_label) = ''
            OR NOT (s.segment_id <=> p.cluster) OR NOT (s.model_run_id <=> p.model_run_id)
            {existing}),
         count(DISTINCT p.scored_at), count(DISTINCT p.model_run_id)
         FROM {source} p FULL OUTER JOIN {legacy} s ON p.customer_id = s.customer_id""")
    if len(rows) != 1 or len(rows[0]) != 5 or any(value is None for value in rows[0]):
        raise RuntimeError("Incomplete score/segment reconciliation")
    if any(type(value) not in (int, str) or not re.fullmatch(r"0|[1-9][0-9]{0,18}", str(value))
           or int(value) > 2**63 - 1 for value in rows[0]):
        raise RuntimeError("Incomplete score/segment reconciliation counts")
    n, unique, bad, times, runs = map(int, rows[0])
    if n == 0 or n != unique or bad or times != 1 or runs != 1:
        raise RuntimeError("Existing scores and segments do not form a consistent generation")


def execute_reader_statement(service, warehouse, statement, *, clock=time.monotonic, pause=time.sleep):
    deadline = clock() + 180
    run = service.execute_statement(warehouse_id=warehouse,statement=statement,wait_timeout="10s")
    identity = run.statement_id
    if not isinstance(identity, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", identity):
        raise RuntimeError("Invalid score reader SQL statement identity")
    state = None
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    try:
        while True:
            if run.statement_id != identity:
                raise RuntimeError("Score reader SQL statement identity changed")
            state = run.status.state.value
            if state in terminal:
                break
            if state not in {"PENDING", "RUNNING"} or clock() >= deadline:
                raise RuntimeError("Score reader SQL statement completion is uncertain")
            pause(min(2, max(0, deadline - clock())))
            if clock() >= deadline:
                raise RuntimeError("Score reader SQL statement completion is uncertain")
            run = service.get_statement(identity)
    except Exception:
        if state not in terminal:
            try:
                service.cancel_execution(identity)
            except Exception:
                pass
        raise
    if state != "SUCCEEDED":
        raise RuntimeError(f"Score reader SQL statement ended in {state}")
    if clock() >= deadline:
        raise TimeoutError("Score reader SQL statement exceeded its budget")
    return checked_inline_rows(run, "Incomplete score reader SQL evidence")


def prepare(client, warehouse, catalog):
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Expected catalog identifier")
    if not isinstance(warehouse, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", warehouse):
        raise ValueError("Expected warehouse identifier")
    def sql(statement):
        return execute_reader_statement(client.statement_execution, warehouse, statement)

    source = catalog+".retail_ml.churn_predictions"
    legacy = catalog+".retail_ml.customer_segments"
    def acl(table):
        permissions = set()
        token = None
        seen = set()
        for _ in range(20):
            page = client.grants.get("table", table, max_results=0, page_token=token)
            for grant in page.privilege_assignments or ():
                if not isinstance(grant.principal, str) or not grant.principal.strip():
                    raise RuntimeError("Missing score reader grant principal")
                permissions.update((grant.principal, privilege.value) for privilege in grant.privileges or ())
            token = page.next_page_token
            if token is None or token == "":
                return permissions
            if not isinstance(token, str) or not token.strip() or token in seen:
                break
            seen.add(token)
        raise RuntimeError("Incomplete score reader grant inventory")

    def verify_view(new, query):
        actual = client.tables.get(new)
        # Case and spaces inside SQL string literals affect emitted events.
        if not actual.view_definition or actual.view_definition.strip() != query.strip():
            raise RuntimeError("Existing view definition differs: " + new)
        return actual.table_id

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
         WHEN MATCHED AND (p.scoring_run_id IS NULL OR trim(p.scoring_run_id) = ''
                         OR p.segment_label IS NULL OR trim(p.segment_label) = '') THEN UPDATE SET
         segment_label=coalesce(nullif(trim(p.segment_label), ''),s.segment_label),
         scoring_run_id=coalesce(nullif(trim(p.scoring_run_id), ''),sha2(concat_ws('|',p.model_run_id,CAST(p.scored_at AS STRING)),256))""")
        _, still_incomplete = seed_required(sql, source, columns | {"segment_label", "scoring_run_id"})
        if still_incomplete:
            raise RuntimeError("Score lineage remains incomplete after seed")
    for name,query in output_queries(source).items():
        schema = "retail_ml" if name in {"customer_segments","anomaly_scores"} else "retail_monitoring" if name=="anomaly_events" else "retail_gold"
        prefix = f"{catalog}.{schema}."
        new = prefix+"active_"+name
        sql(f"CREATE VIEW IF NOT EXISTS {new} AS {query}")
        view_id = verify_view(new, query)
        if not view_id:
            raise RuntimeError("Missing score reader view identity")
        original_acl = acl(prefix+name)
        initial_acl = acl(new)
        expected_select = {(principal,permission) for principal,permission in original_acl if permission=="SELECT"}
        if initial_acl - expected_select:
            raise RuntimeError("Existing view has unrecognized grants: "+new)
        approved = [PermissionsChange(principal=principal, add=[Privilege.SELECT])
                    for principal, _ in sorted(expected_select - initial_acl)]
        if acl(prefix + name) != original_acl or verify_view(new, query) != view_id:
            raise RuntimeError("Reader grants or destination changed before permission update")
        if approved:
            client.grants.update("table",new,changes=approved)
        if (acl(new) != expected_select or acl(prefix + name) != original_acl
                or verify_view(new, query) != view_id):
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
