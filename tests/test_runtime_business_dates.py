"""Execute the notebook date queries and verify their shared policy identity."""
import ast
from datetime import date
from pathlib import Path
import re
import runpy
import sqlite3

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
POLICY = runpy.run_path(str(ROOT / "retail_quality_policy.py"))
TEMPORAL_CHECKS = {
    "future_orders": "QR007",
    "shipment_delivery_temporal": "QR035",
    "return_date_temporal": "QR036",
}


def runtime_sql():
    nodes = ast.parse((ROOT / "07_runtime_validation.py").read_text()).body
    query_list = next(node.value for node in nodes if isinstance(node, ast.Assign)
                      and any(getattr(t, "id", None) == "queries" for t in node.targets))
    scope = {"CAT": "workspace", "invalid_forecast_evidence": lambda: "TRUE"}
    if "required_business_date_queries" in POLICY:
        scope["reviewed_date_queries"] = POLICY["required_business_date_queries"]("workspace")
    return {name: query for name, query, _ in eval(compile(ast.Expression(query_list), "<validation>", "eval"),
                                             scope) if name in TEMPORAL_CHECKS}


def shipment_projection():
    nodes = ast.parse((ROOT / "02_silver_gold_pipeline.py").read_text()).body
    for node in nodes:
        call = node.value if isinstance(node, ast.Expr) else None
        if isinstance(call, ast.Call) and getattr(call.func, "id", "") == "publish":
            if isinstance(call.args[0], ast.Constant) and call.args[0].value == "retail_silver.fact_shipments":
                return eval(compile(ast.Expression(call.args[2]), "<shipments>", "eval"), {"CAT":"workspace"})
    raise AssertionError("Could not find the published shipment projection")


def portable_sql(query):
    query = query.replace("workspace.retail_bronze.", "").replace("current_date()", "'2026-12-12'")
    return re.sub(r"TRY_CAST\(([^()]+) AS DATE\)", r"fixture_parse(\1)", query, flags=re.I)


def fixture_date(value):
    try:
        return date.fromisoformat(value).isoformat()
    except (TypeError, ValueError):
        return None


def test_validator_matches_reviewed_rules_and_fails_closed_on_invalid_dates():
    rule_sql = {row[0]: row[8] for row in POLICY["reviewed_rules"]("workspace")}
    assert {name: rule_sql[rule] for name, rule in TEMPORAL_CHECKS.items()} == runtime_sql()
    with sqlite3.connect(":memory:") as db:
        db.create_function("fixture_parse", 1, fixture_date)
        db.execute("CREATE TABLE orders (order_id INT, order_date TEXT)")
        db.executemany("INSERT INTO orders VALUES (?,?)", [
            (1, None), (2, "wrong"), (3, "2025-02-29"), (4, "2024-02-29"),
            (5, "2026-12-12"), (6, "2026-12-13")])
        db.execute("CREATE TABLE shipments (ship_date TEXT, actual_delivery TEXT)")
        db.executemany("INSERT INTO shipments VALUES (?,?)", [
            (None, None), ("2026-12-13", None), ("2026-12-10", "bad"),
            ("2026-12-10", "2026-12-09"), ("2026-12-10", "2026-12-13"),
            ("2026-12-10", None), ("2026-12-10", "2026-12-12")])
        db.execute("CREATE TABLE returns (order_id INT, return_date TEXT)")
        db.executemany("INSERT INTO returns VALUES (?,?)", [
            (1, "2026-10-01"), (2, "2026-10-01"), (4, None), (4, "2026-02-30"),
            (4, "2024-02-29"), (4, "2026-12-13"), (4, "2026-12-12")])
        observed = {name: db.execute(portable_sql(q)).fetchone()[0] for name, q in runtime_sql().items()}
        assert observed == {"future_orders": 4, "shipment_delivery_temporal": 5, "return_date_temporal": 6}


def test_shipment_projection_distinguishes_invalid_or_missing_from_late():
    dates = [
        ("2026-12-10", "2026-12-11", "2026-12-12"),
        ("2026-12-10", "2026-12-12", "2026-12-12"),
        ("2026-12-10", "invalid", "2026-12-12"),
        ("2026-12-10", "2026-12-12", "2025-02-29"),
        ("2026-12-10", "2026-12-12", None),
        ("2026-12-10", "2026-12-09", "2026-12-10"),
        ("2026-12-10", "2026-12-11", "2026-12-13"),
        (None, "2026-12-12", "2026-12-12"),
    ]
    with sqlite3.connect(":memory:") as db:
        db.create_function("fixture_parse", 1, fixture_date)
        db.execute("""CREATE TABLE shipments (
            shipment_id INT, order_id INT, carrier TEXT, tracking_number TEXT, status TEXT,
            ship_date TEXT, estimated_delivery TEXT, actual_delivery TEXT, weight_kg DOUBLE)""")
        db.executemany("""INSERT INTO shipments (shipment_id, ship_date, estimated_delivery, actual_delivery)
                          VALUES (?,?,?,?)""", [(i, *item) for i, item in enumerate(dates)])
        result = db.execute(f"SELECT delivered_on_time FROM ({portable_sql(shipment_projection())}) ORDER BY shipment_id")
        assert [row[0] for row in result] == [0, 1, None, None, None, None, None, None]


def execute_curation_preflight(db):
    """Execute the setup cell against fixture SQL before its first publication write."""
    from types import SimpleNamespace
    from unittest.mock import Mock

    nodes = ast.parse((ROOT / "02_silver_gold_pipeline.py").read_text()).body
    start = next(i for i, node in enumerate(nodes) if isinstance(node, ast.Assign)
                 and ast.unparse(node.targets[0]) == "batch_ids")
    end = next(i for i, node in enumerate(nodes) if isinstance(node, ast.Expr)
               and getattr(getattr(node.value, "func", None), "id", None) == "begin_publication")

    def query(statement):
        return SimpleNamespace(first=lambda: db.execute(portable_sql(statement)).fetchone())

    begin = Mock()
    scope = dict(spark=SimpleNamespace(sql=query), CAT="workspace", MANIFEST="manifest",
                 PUBLICATION="publication", RUN_ID="attempt", CURATION_VERSION="revision",
                 publication="previous", batches=[SimpleNamespace(batch_id="daily_20261212")],
                 begin_publication=begin, required_business_date_queries=POLICY["required_business_date_queries"])
    preflight = compile(ast.Module(body=nodes[start:end + 1], type_ignores=[]), "<curation-preflight>", "exec")
    return begin, lambda: exec(preflight, scope)


def test_business_date_corruption_blocks_curation_without_opening_publication():
    import pytest

    with sqlite3.connect(":memory:") as db:
        db.create_function("fixture_parse", 1, fixture_date)
        db.execute("CREATE TABLE orders (order_date TEXT)")
        db.execute("CREATE TABLE customers (registration_date TEXT)")
        db.execute("INSERT INTO orders VALUES ('2026-12-12')")
        db.execute("INSERT INTO customers VALUES ('2024-02-29')")
        begin, execute = execute_curation_preflight(db)
        for table, rule in (("customers", "QR004"), ("orders", "QR007")):
            for invalid in (None, "wrong", "2025-02-29", "2026-12-13"):
                cursor = db.execute(f"INSERT INTO {table} VALUES (?)", (invalid,))
                with pytest.raises(RuntimeError, match=rule):
                    execute()
                begin.assert_not_called()
                db.execute(f"DELETE FROM {table} WHERE rowid = ?", (cursor.lastrowid,))
        execute()
        begin.assert_called_once()
        assert begin.call_args.args[1:] == (
            "publication", "attempt", "revision", ["daily_20261212"], "previous"
        )


def test_diagnostic_separates_missing_malformed_and_late_delivery():
    sql = (ROOT.parent / "sql/shipment_date_evidence.sql").read_text()
    sql = sql.replace("IDENTIFIER(:target_catalog || '.retail_bronze.shipments')", "shipments")
    with sqlite3.connect(":memory:") as db:
        db.create_function("fixture_parse", 1, fixture_date)
        db.execute("CREATE TABLE shipments(ship_date TEXT, estimated_delivery TEXT, actual_delivery TEXT)")
        db.executemany("INSERT INTO shipments VALUES (?,?,?)", [
            ("2026-12-01", "2026-12-02", "2026-12-02"),
            ("2026-12-01", "2026-12-02", "2026-12-03"),
            ("2026-12-01", "2026-12-02", None),
            ("2026-12-01", None, "2026-12-02"),
            ("2026-12-01", "bad", None),
            ("2026-12-01", None, "bad"),
            (None, None, None),
            ("2026-12-01", "2026-12-02", "2026-11-30"),
            ("2026-12-01", "2026-12-02", "2026-12-13"),
        ])
        assert dict(db.execute(portable_sql(sql))) == {"INVALID": 5, "UNKNOWN": 2, "ON_TIME": 1, "LATE": 1}
