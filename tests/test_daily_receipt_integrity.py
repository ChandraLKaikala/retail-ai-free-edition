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


def test_historical_bootstrap_refuses_ambiguous_receipt_or_later_ingestion():
    from datetime import date
    from types import SimpleNamespace
    from unittest.mock import Mock

    source = NOTEBOOK.read_text(encoding="utf-8")
    segment = source.split("# DBTITLE 1,Historical Snapshot and Existing Catalog Adoption", 1)[1]
    block = compile(segment.split("# COMMAND ----------", 1)[0], "<historical bootstrap>", "exec")
    anchor = date(2026, 9, 21)
    started = SimpleNamespace(business_date=anchor, status="STARTED", expected_rows=326308,
                              bronze_completed_at=None, curated_completed_at=None)
    adopted = SimpleNamespace(business_date=anchor, status="CURATED", expected_rows=0,
                              bronze_completed_at=object(), curated_completed_at=object())

    def run(receipts, other_batch=False, tables=("orders", "payments")):
        writes, calls = [], []
        initializer = Mock()

        def sql(query, args=None):
            calls.append(query)
            if "SELECT" in query and "WHERE batch_id = :batch_id" in query:
                return SimpleNamespace(first=lambda: next(iter(receipts), None), collect=lambda: receipts)
            if "SELECT" in query and "WHERE" in query:
                return SimpleNamespace(first=lambda: object() if other_batch else None)
            if query.startswith("SHOW TABLES"):
                return SimpleNamespace(collect=lambda: [SimpleNamespace(tableName=name) for name in tables])
            writes.append(query)
            raise AssertionError("Unreviewed SQL mutation")

        scope = dict(spark=SimpleNamespace(sql=sql), MANIFEST="fixture.manifest", BRONZE="fixture.bronze",
                     SNAPSHOT="snapshot_v1", BASE=anchor, BASELINE_TABLES={"orders", "payments"},
                     initialize_snapshot=initializer, finish_bronze=Mock())
        return scope, writes, calls, initializer

    import pytest

    for receipts, other_batch, message in [
        ([started, adopted], False, "Ambiguous"),
        ([started], True, "later"),
        ([SimpleNamespace(**{**vars(started), "expected_rows": 0})], False, "bootstrap"),
        ([SimpleNamespace(**{**vars(started), "status": "UNKNOWN"})], False, "bootstrap"),
        ([], True, "later"),
    ]:
        scope, writes, _, initializer = run(receipts, other_batch)
        with pytest.raises(RuntimeError, match=message):
            exec(block, scope)
        assert writes == []
        initializer.assert_not_called()

    # Restart a genuinely incomplete first initialization, and accept an
    # already-completed adoption receipt without mutating its tables.
    scope, _, _, initializer = run([started], tables=("orders",))
    exec(block, scope)
    initializer.assert_called_once_with()
    scope["finish_bronze"].assert_called_once_with("snapshot_v1")
    scope, writes, _, initializer = run([adopted], other_batch=True)
    exec(block, scope)
    assert writes == []
    initializer.assert_not_called()
