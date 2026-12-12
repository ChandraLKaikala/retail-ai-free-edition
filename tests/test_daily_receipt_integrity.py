"""Run the Bronze daily receipt preflight predicate on isolated receipt rows."""
import ast
from pathlib import Path
import sqlite3

NOTEBOOK = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py"


def test_daily_receipt_requires_consistent_date_id_and_status():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    node = next(node for node in tree.body if isinstance(node, ast.Assign) and any(
        isinstance(target, ast.Name) and target.id == "invalid_daily" for target in node.targets
    ))
    expression = node.value.func.value.args[0]
    sql = eval(compile(ast.Expression(expression), "<daily-receipts>", "eval"), {"MANIFEST": "fixture"})
    # Port the two date/substring functions for the SQLite fixture.
    sql = (sql.replace("LEFT(batch_id, 6)", "substr(batch_id, 1, 6)")
           .replace("concat('daily_', date_format(business_date, 'yyyyMMdd'))",
                    "'daily_' || strftime('%Y%m%d', business_date)"))
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE fixture (batch_id TEXT, business_date TEXT, status TEXT)")
        bindings = {"cutover": "daily_cutover_v2"}
        db.executemany("INSERT INTO fixture VALUES(?,?,?)", [
            ("daily_cutover_v2", "2026-12-08", "CURATED"),
            ("daily_20261209", "2026-12-09", "CURATED"),
            ("daily_20261210", "2026-12-10", "STARTED"),
        ])
        assert db.execute(sql, bindings).fetchone() is None
        invalid = [
            ("daily_20261212", "2026-12-11", "CURATED"),
            ("daily_20261211", None, "CURATED"),
            ("daily_20261211", "2026-12-11", None),
            ("daily_20261211", "2026-12-11", "UNKNOWN"),
            ("daily_invalid", "2026-12-11", "CURATED"),
        ]
        for row in invalid:
            db.execute("INSERT INTO fixture VALUES(?,?,?)", row)
            assert db.execute(sql, bindings).fetchone() == (1,)
            db.execute("DELETE FROM fixture WHERE rowid=(SELECT MAX(rowid) FROM fixture)")
