"""Run bounded, read-only temporal SQL checks against a Databricks warehouse."""
import argparse
import ast
from pathlib import Path
import re
import time

from databricks.sdk import WorkspaceClient

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"


def notebook_query(fragment, catalog):
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    strings = [n for n in ast.walk(tree) if isinstance(n, ast.JoinedStr)]
    matches = [n for n in strings if any(
        isinstance(part, ast.Constant) and isinstance(part.value, str) and fragment in part.value
        for part in n.values)]
    assert len(matches) == 1
    ns = {"CAT": catalog, "ML": catalog+".retail_ml", "OPS": catalog+".retail_monitoring"}
    return "".join(p.value if isinstance(p, ast.Constant) else ns[p.value.id] for p in matches[0].values)


def check(sql, catalog):
    days = """(SELECT explode(sequence(DATE '2023-12-01',DATE '2024-07-01')) AS business_date
     UNION ALL SELECT explode(sequence(DATE '2024-07-03',DATE '2024-10-01')) AS business_date)"""
    coverage = catalog + ".retail_monitoring.ingestion_date_coverage"
    cutoffs = notebook_query("SELECT DISTINCT business_date", catalog).replace(coverage, days)
    assert sql(cutoffs) == [["2024-10-01","2024-07-01"]]
    outcomes = notebook_query("WITH cutoffs AS", catalog).split(" t USING (",1)[1].rsplit(") obs",1)[0]
    outcomes = outcomes.replace(coverage, days).replace(catalog+".retail_ml.churn_monitor_sample",
        """(SELECT * FROM VALUES (DATE '2024-06-01','1','a'),(DATE '2024-06-05','1','b'),
        (DATE '2024-06-01','1','c') AS ss(feature_cutoff,model_version,customer_id))""")
    outcomes = outcomes.replace(catalog+".retail_silver.fact_orders",
        "(SELECT * FROM VALUES ('a','A1',DATE '2024-06-28') AS oo(customer_id,order_id,order_date))")
    assert sql("SELECT customer_id,actual FROM ("+outcomes+") ORDER BY customer_id") == [["a","0"],["b",None],["c","1"]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", default="workspace")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args.catalog):
        parser.error("Expected an unquoted catalog identifier")
    service = WorkspaceClient().statement_execution

    def execute(statement):
        run = service.execute_statement(statement=statement, warehouse_id=args.warehouse_id, wait_timeout="10s")
        deadline = time.monotonic() + 90
        while run.status.state.value in {"PENDING","RUNNING"} and time.monotonic() < deadline:
            time.sleep(2)
            run = service.get_statement(run.statement_id)
        if run.status.state.value != "SUCCEEDED":
            raise RuntimeError(f"SQL smoke {run.statement_id}: {run.status.state.value}")
        return run.result.data_array

    check(execute, args.catalog)
    print("Temporal window and delayed-label checks passed")
