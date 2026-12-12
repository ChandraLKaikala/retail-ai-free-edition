"""Exercise the daily notebook reconciliation predicates on isolated business keys."""
import ast
from pathlib import Path
import sqlite3

NOTEBOOK = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py"


def test_daily_receipt_checks_exact_business_keys_not_only_counts():
    import re

    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    statement = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.JoinedStr) and any(
            isinstance(value, ast.Constant) and "WHERE _batch_id = :batch" in value.value
            for value in node.values
        ) and sum(
            isinstance(value, ast.Constant) and "UNION ALL SELECT COUNT(*)" in value.value
            for value in node.values
        ) == 2
    )
    sql = eval(compile(ast.Expression(statement), "<daily reconciliation>", "eval"), {"BRONZE": "bronze"})
    sql = (sql.replace("bronze.", "").replace("RLIKE", "REGEXP").replace("<=>", "IS")
           .replace("TRY_CAST(order_date AS DATE)", "date(order_date)")
           .replace("TRY_CAST(payment_date AS DATE)", "date(payment_date)")
           .replace("TRY_CAST(substr(", "CAST(substr(")
           .replace("COUNT_IF(", "SUM("))
    batch = {
        "batch": "daily_20261209", "business_date": "2026-12-09", "expected": 30,
        "order_pattern": "^ORDD20261209[0-9]{3}$", "item_pattern": "^ITMD20261209[0-9]{3}$",
        "payment_pattern": "^PAYD20261209[0-9]{3}$",
    }
    with sqlite3.connect(":memory:") as db:
        db.create_function("regexp", 2, lambda expression, value: value is not None and re.search(expression, value) is not None)
        db.create_function("concat", 2, lambda prefix, suffix: prefix + (suffix or ""))
        db.executescript("""
            CREATE TABLE orders (order_id TEXT, order_date TEXT, _batch_id TEXT);
            CREATE TABLE order_items (item_id TEXT, order_id TEXT, _batch_id TEXT);
            CREATE TABLE payments (payment_id TEXT, order_id TEXT, payment_date TEXT, _batch_id TEXT);
        """)
        for i in range(1, 31):
            suffix = f"D20261209{i:03d}"
            order_id = "ORD" + suffix
            db.execute("INSERT INTO orders VALUES (?, ?, ?)", (order_id, batch["business_date"], batch["batch"]))
            db.execute("INSERT INTO order_items VALUES (?, ?, ?)", ("ITM"+suffix, order_id, batch["batch"]))
            db.execute("INSERT INTO payments VALUES (?, ?, ?, ?)", ("PAY"+suffix, order_id, batch["business_date"], batch["batch"]))
        assert db.execute(sql, batch).fetchall() == [(30, 30, 0)] * 3

        for statement, row, expected in [
            ("UPDATE orders SET order_id='ORDD20261209001' WHERE order_id='ORDD20261209030'", 0, (30, 29, 0)),
            ("UPDATE orders SET order_id='ORDD20261209031' WHERE order_id='ORDD20261209030'", 0, (30, 30, 1)),
            ("UPDATE orders SET order_date=NULL WHERE order_id='ORDD20261209030'", 0, (30, 30, 1)),
            ("UPDATE order_items SET order_id='ORDD20261209001' WHERE item_id='ITMD20261209030'", 1, (30, 30, 1)),
            ("UPDATE payments SET payment_date='2026-12-10' WHERE payment_id='PAYD20261209030'", 2, (30, 30, 1)),
        ]:
            db.execute("SAVEPOINT displaced")
            db.execute(statement)
            assert db.execute(sql, batch).fetchall()[row] == expected
            db.execute("ROLLBACK TO displaced")
            db.execute("RELEASE displaced")
