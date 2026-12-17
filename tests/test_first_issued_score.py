"""Execute the notebook's insert-only sample contract across two score generations."""
import ast
from pathlib import Path
import sqlite3
import re



NOTEBOOK = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"


def test_first_issued_sample_preserves_legacy_unknowns_and_original_run():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf8"))
    merges = [node for node in ast.walk(tree) if isinstance(node, ast.JoinedStr)
              and "MERGE INTO {ML}.churn_monitor_sample t USING (" in ast.unparse(node)]
    statement = next(node for node in merges if "churn_predicted" in ast.unparse(node))
    names = {"ML": "main", "score_source": "scores"}
    sql = "".join(part.value if isinstance(part, ast.Constant) else names[part.value.id]
                  for part in statement.values)
    source, on, columns, values = re.search(
        r"USING \((.+)\) s\s+ON (.*?)\s+WHEN NOT MATCHED THEN INSERT \((.+?)\) VALUES\((.+?)\)$",
        sql, re.S).groups()
    assert "WHEN MATCHED" not in sql
    assert "LIMIT 1000" in source
    db = sqlite3.connect(":memory:")
    db.create_function("xxhash64", 1, lambda v: 0)
    db.execute("CREATE TABLE churn_monitor_sample(feature_cutoff,model_version,customer_id,predicted,actual,observed_through,scoring_run_id,model_run_id,scoring_publication_id)")
    db.execute("INSERT INTO churn_monitor_sample VALUES('day','15','legacy',0,1,'end',NULL,NULL,NULL)")
    db.execute("CREATE TABLE scores(feature_cutoff,model_version,customer_id,churn_predicted,scoring_run_id,model_run_id,scoring_publication_id)")
    insert = f"""INSERT INTO churn_monitor_sample ({columns}) SELECT {values} FROM ({source}) s
                WHERE NOT EXISTS (SELECT 1 FROM churn_monitor_sample t WHERE {on})"""
    for run, prediction in [('original',1),('revision',0)]:
        db.execute('DELETE FROM scores')
        db.executemany('INSERT INTO scores VALUES(?,?,?,?,?,?,?)',
                       [('day','15',key,prediction,run,'fit','pub-'+run) for key in ('legacy','new')])
        db.execute(insert)
    assert db.execute("SELECT * FROM churn_monitor_sample ORDER BY customer_id").fetchall() == [
        ('day','15','legacy',0,1,'end',None,None,None),
        ('day','15','new',1,None,None,'original','fit','pub-original'),
    ]
