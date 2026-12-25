"""Offline curation budget and date refresh guards."""
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py").read_text(encoding="utf-8")

def test_pending_batch_budget_precedes_publication():
    assert "ORDER BY batch_id LIMIT {MAX_CURATION_BATCHES + 1}" in SOURCE
    assert SOURCE.index("if len(batches) > MAX_CURATION_BATCHES:") < SOURCE.index("begin_publication(spark")
    assert "from retail_publication import MAX_CURATION_BATCHES" in SOURCE
    assert "MAX_CURATION_BATCHES = 1000" in (ROOT / "RetailAI_EndToEnd_Lakehouse/retail_publication.py").read_text()

def test_recency_refresh_checks_both_derived_dates():
    assert "OR NOT (days_since_last_order <=> datediff(current_date(), last_order_date))" in SOURCE
    assert "WHERE NOT (tenure_days <=> datediff(current_date(), registration_date))" in SOURCE


def test_affected_sales_keys_include_null_channel_groups():
    import ast
    import sqlite3

    notebook = ast.parse(SOURCE)
    mapping = next(node for node in notebook.body if isinstance(node, ast.Assign)
                   and getattr(node.targets[0], "id", None) == "incremental_gold")
    filters = ast.literal_eval(mapping.value)
    delete = next(node for node in ast.walk(notebook) if isinstance(node, ast.JoinedStr)
                  and any(isinstance(value, ast.Constant) and isinstance(value.value, str)
                          and "SELECT DISTINCT k.order_date, k.channel FROM _changed_orders k" in value.value
                          for value in node.values))
    delete_sql = eval(compile(ast.Expression(delete), "<retail-sales-delete>", "eval"), {"CAT": "fixture"})
    # SQLite has no MERGE or LEFT ANTI JOIN. Keep both real matching predicates
    # and use NOT EXISTS to exercise the same source/target selection.
    parts = delete_sql.split("LEFT ANTI JOIN fixture.retail_silver.fact_orders f", 1)
    source_on, target_on = parts[1].split(") s ON ", 1)
    source_on = source_on.strip().removeprefix("ON ")
    target_on = target_on.split("WHEN MATCHED", 1)[0].strip()
    predicate = filters["daily_sales_summary"].replace("<=>", "IS")
    source_on = source_on.replace("<=>", "IS")
    target_on = target_on.replace("<=>", "IS")
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE _changed_orders(order_date TEXT, channel TEXT);
            INSERT INTO _changed_orders VALUES ('2026-12-10', NULL), ('2026-12-11', NULL);
            CREATE TABLE fact_orders(order_date TEXT, channel TEXT);
            INSERT INTO fact_orders VALUES ('2026-12-11', NULL), ('2026-12-11', 'Online');
            CREATE TABLE daily_sales_summary(order_date TEXT, channel TEXT);
            INSERT INTO daily_sales_summary VALUES ('2026-12-10', NULL), ('2026-12-11', NULL);
        """)
        assert db.execute(f"SELECT f.order_date, f.channel FROM fact_orders f WHERE {predicate}").fetchall() == [
            ("2026-12-11", None)
        ]
        sql = f"""
            SELECT t.order_date, t.channel FROM daily_sales_summary t JOIN (
                SELECT DISTINCT k.order_date, k.channel FROM _changed_orders k
                WHERE NOT EXISTS (SELECT 1 FROM fact_orders f WHERE {source_on})
            ) s ON {target_on}
        """
        assert db.execute(sql).fetchall() == [("2026-12-10", None)]
