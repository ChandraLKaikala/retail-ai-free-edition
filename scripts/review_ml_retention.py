"""List expired sample cohorts and old failed model artifacts for owner review."""
import argparse
import re
import time
from datetime import date
from warehouse_inline_rows import checked_inline_rows

MAX_INVENTORY_ROWS = 10000

def read_inventory(service, warehouse, statement, *, clock=time.monotonic, pause=time.sleep):
    """No partial result may be used as evidence that an artifact is unreferenced."""
    deadline = clock() + 90
    result = service.execute_statement(warehouse_id=warehouse, statement=statement, wait_timeout="10s",
                                       row_limit=MAX_INVENTORY_ROWS + 1)
    pending = {"PENDING", "RUNNING"}
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    statement_id = getattr(result, "statement_id", None)
    if not isinstance(statement_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", statement_id):
        raise RuntimeError("Invalid retention statement identity")
    state = None
    try:
        while True:
            if getattr(result, "statement_id", None) != statement_id:
                raise RuntimeError("Retention statement identity changed")
            raw = getattr(getattr(result, "status", None), "state", None)
            reported = getattr(raw, "value", raw)
            if not isinstance(reported, str) or reported not in pending | terminal:
                raise RuntimeError("Invalid retention statement status")
            state = reported
            if state in terminal:
                break
            if clock() >= deadline:
                raise TimeoutError("Retention inventory exceeded its polling budget")
            pause(min(1, max(0, deadline-clock())))
            if clock() >= deadline:
                raise TimeoutError("Retention inventory exceeded its polling budget")
            result = service.get_statement(statement_id)
        if state != "SUCCEEDED":
            raise RuntimeError("Retention query did not succeed")
        if clock() >= deadline:
            raise TimeoutError("Retention inventory exceeded its polling budget")
        return checked_inline_rows(result, "Retention reference inventory is incomplete",
                                   require_manifest=True, row_limit=MAX_INVENTORY_ROWS)
    except Exception:
        if state not in terminal:
            try:
                service.cancel_execution(statement_id)
            except Exception:
                pass
        raise


def run_identity(value):
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def version_identity(value):
    return (type(value) is int and 0 < value < 2**63) or (
        type(value) is str and bool(re.fullmatch(r"[1-9][0-9]{0,18}", value)) and int(value) < 2**63)


def validate_cohorts(rows):
    seen = set()
    for row in rows:
        if len(row) != 3 or not version_identity(row[1]) or not version_identity(row[2]):
            raise RuntimeError("Malformed retention cohort evidence")
        try:
            stamp = date.fromisoformat(row[0])
            if stamp.isoformat() != row[0]:
                raise ValueError("not canonical")
        except (TypeError, ValueError) as error:
            raise RuntimeError("Malformed retention cohort date") from error
        key = (stamp, str(row[1]))
        if key in seen:
            raise RuntimeError("Duplicate retention cohort evidence")
        seen.add(key)
    return rows


def review(client, warehouse, catalog):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Expected unquoted catalog identifier")
    ml = catalog+".retail_ml"

    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", warehouse):
        raise ValueError("Expected existing warehouse identifier")

    def query(statement):
        return read_inventory(client.statement_execution, warehouse, statement)

    # Aggregate full cohorts before filtering. A single expired row or a
    # positive but stale summary must never certify partial sample history.
    cohorts = query(f"""WITH eligible AS (
      SELECT feature_cutoff,model_version,MIN(model_run_id) AS model_run_id,count(*) AS rows_for_review,
             2.0*count(CASE WHEN actual=1 AND predicted=1 THEN 1 END)
               /nullif(sum(actual)+sum(predicted),0) AS sample_f1
      FROM {ml}.churn_monitor_sample
      WHERE date_add(feature_cutoff,30)<date_sub(current_date(),365)
      GROUP BY feature_cutoff,model_version
      HAVING count(*)<=1000 AND count(*)=count(DISTINCT customer_id) AND count(DISTINCT model_run_id)=1
        AND count(*)=count(CASE WHEN actual IN (0,1) AND predicted IN (0,1)
          AND observed_through=date_add(feature_cutoff,30)
          AND trim(customer_id)<>'' AND customer_id=trim(customer_id) AND trim(model_run_id)<>''
          AND trim(scoring_run_id)<>'' AND trim(scoring_publication_id)<>'' THEN 1 END)
    )
    SELECT s.feature_cutoff,s.model_version,s.rows_for_review FROM eligible s
    WHERE s.rows_for_review>0
      AND EXISTS (SELECT 1 FROM {ml}.model_monitor_history h
        WHERE h.feature_cutoff=s.feature_cutoff AND h.model_version=s.model_version
        GROUP BY h.feature_cutoff,h.model_version
        HAVING count(*)=1 AND MAX(h.matured_sample_size)=s.rows_for_review AND MAX(h.model_run_id)=s.model_run_id
          AND (MAX(h.matured_f1)=s.sample_f1 OR (MAX(h.matured_f1) IS NULL AND s.sample_f1 IS NULL)))
    ORDER BY s.feature_cutoff,s.model_version LIMIT {MAX_INVENTORY_ROWS + 1}""")
    validate_cohorts(cohorts)
    protected = query(f"""SELECT DISTINCT model_run_id FROM (
      SELECT model_run_id FROM {ml}.churn_predictions UNION ALL
      SELECT model_run_id FROM {ml}.model_monitor_history UNION ALL
      SELECT model_run_id FROM {ml}.scoring_feature_profiles UNION ALL
      SELECT model_run_id FROM {ml}.churn_monitor_sample WHERE model_run_id IS NOT NULL UNION ALL
      SELECT get_json_object(payload,'$.churn_model.run_id') FROM {ml}.verified_releases UNION ALL
      SELECT get_json_object(payload,'$.segmentation_model.run_id') FROM {ml}.verified_releases)
      LIMIT {MAX_INVENTORY_ROWS + 1}""")
    if any(len(row) != 1 or not run_identity(row[0]) for row in protected):
        raise RuntimeError("Incomplete protected model run lineage; no candidates returned")
    runs = {row[0] for row in protected}
    now_ms = int(time.time() * 1000)
    cutoff_ms = now_ms - 90 * 86400 * 1000
    failed = []
    for name in ("churn_model", "segmentation_model"):
        seen_versions = set()
        for index, v in enumerate(client.model_versions.list(f"{ml}.{name}")):
            if index >= 500:
                raise RuntimeError("Registry retention inventory exceeds 500 versions; no candidates returned")
            for field, expected in (("catalog_name", catalog), ("schema_name", "retail_ml"), ("model_name", name)):
                reported = getattr(v, field, None)
                if reported is not None and (not isinstance(reported, str) or reported.lower() != expected.lower()):
                    raise RuntimeError("Registry response refers to a different model")
            version = getattr(v, "version", None)
            if not version_identity(version) or str(version) in seen_versions:
                raise RuntimeError("Invalid or duplicate registry version identity")
            seen_versions.add(str(version))
            raw = getattr(v, "status", None)
            status = getattr(raw, "value", raw)
            if status not in ("PENDING_REGISTRATION", "FAILED_REGISTRATION", "READY"):
                raise RuntimeError("Unknown registry version status")
            run_id = getattr(v, "run_id", None)
            if not run_identity(run_id):
                raise RuntimeError("Missing registry run lineage; no candidates returned")
            created = getattr(v, "created_at", None)
            if type(created) is not int or not 0 < created <= now_ms:
                raise RuntimeError("Invalid registry creation timestamp")
            # A failed registration can share its artifact run with a READY
            # or pending version of either registered model.
            if status != "FAILED_REGISTRATION" or getattr(v, "aliases", None) or created >= cutoff_ms:
                runs.add(run_id)
            else:
                failed.append((name, version, run_id))
    return cohorts, [item for item in failed if item[2] not in runs]


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id",required=True)
    parser.add_argument("--catalog",default="workspace")
    args=parser.parse_args()
    from databricks.sdk import WorkspaceClient
    cohorts,artifacts=review(WorkspaceClient(),args.warehouse_id,args.catalog)
    print("Mature sample cohorts beyond one year:",cohorts)
    print("Unreferenced failed registrations beyond 90 days requiring review:",artifacts)
