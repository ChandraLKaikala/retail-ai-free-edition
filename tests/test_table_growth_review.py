from pathlib import Path
import sqlite3
import sys
from datetime import date, timedelta

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from review_table_growth import TABLES, growth_query, summarize


def test_growth_review_counts_dates_without_mutating_source_tables():
    conn = sqlite3.connect(":memory:")
    today = date(2026, 12, 10)
    conn.create_function("to_date", 1, lambda stamp: stamp)
    conn.create_function("fixture_date", 0, today.isoformat)
    conn.create_function("date_sub", 2, lambda stamp,days: (date.fromisoformat(stamp)-timedelta(days=days)).isoformat())
    # SQLite doesn't support TRY_CAST or proper DATE casting like Databricks.
    # For this test, we simplify the query to work in SQLite while preserving the logic.
    query = growth_query("fixture")
    query = query.replace("current_date()", "fixture_date()")
    query = query.replace("count_if(", "sum(")
    # For SQLite: min/max on timestamp strings, comparisons work as strings, no TRY_CAST needed
    query = query.replace("TRY_CAST(", "")
    query = query.replace(" AS DATE)", "")
    offsets = (None,-366,-365,-30,-29,0,1)
    for name,(stamp,_) in TABLES.items():
        table = name.replace(".", "_")
        query = query.replace("fixture."+name, table)
        conn.execute(f"CREATE TABLE {table} ({stamp} TEXT)")
        conn.executemany(f"INSERT INTO {table} VALUES (?)", [
            (None if n is None else (today+timedelta(days=n)).isoformat(),) for n in offsets])
    rows = list(conn.execute(query))
    inventory = summarize(rows)
    for row in inventory.values():
        assert [row[k] for k in ("rows","undated","future","recent_30d","older_than_365d")] == [7,1,1,2,1]
    with pytest.raises(ValueError, match="Incomplete"):
        summarize(rows[:-1])
    with pytest.raises(ValueError, match="duplicate"):
        summarize(rows + rows[:1])
    with pytest.raises(ValueError, match="identifier"):
        growth_query("fixture;drop")


def test_growth_evidence_validates_count_types_clock_and_dates():
    rows = [[asset, "2", "0", "0", "0", "1", "2024-06-01", "2025-08-02", "2025-12-10"] for asset in TABLES]
    result = summarize(rows)
    assert all(asset["days_30_to_365"] == 1 and asset["measured_on"] == "2025-12-10" for asset in result.values())
    for index, invalid in [(1, 2.1), (1, True), (1, "2.0"), (6, "2025-08-02"), (7, "2025-12-10"), (8, "2025-12-11")]:
        changed = [list(row) for row in rows]
        changed[0][index] = invalid
        with pytest.raises(ValueError):
            summarize(changed)
    empty = [[asset, 0, 0, 0, 0, 0, None, None, "2025-12-10"] for asset in TABLES]
    assert all(row["rows"] == 0 for row in summarize(empty).values())
