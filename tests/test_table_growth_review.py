from pathlib import Path
import sqlite3
import re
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
    def cast_fixture(stamp):
        try:
            return date.fromisoformat(stamp).isoformat()
        except (TypeError, ValueError):
            return None

    conn.create_function("cast_fixture", 1, cast_fixture)
    # Preserve the query's SQL structure. Native TRY_CAST is tested separately.
    query = growth_query("fixture").replace("current_date()", "fixture_date()").replace("count_if(", "sum(")
    query = re.sub(r"TRY_CAST\(([^()]+) AS DATE\)", r"cast_fixture(\1)", query)
    offsets = (None, -366, -365, -30, -29, 0, 1)
    for name,(stamp,_) in TABLES.items():
        table = name.replace(".", "_")
        query = query.replace("fixture."+name, table)
        conn.execute(f"CREATE TABLE {table} ({stamp} TEXT)")
        conn.executemany(f"INSERT INTO {table} VALUES (?)", [
            (None if n is None else (today+timedelta(days=n)).isoformat(),) for n in offsets] + [("impossible-date",)])
    rows = list(conn.execute(query))
    inventory = summarize(rows)
    for row in inventory.values():
        assert [row[k] for k in ("rows","undated","future","recent_30d","older_than_365d")] == [8,2,1,2,1]
        assert row["days_30_to_365"] == 2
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


def test_optional_genai_growth_inventory_uses_authored_history_dates_without_payloads():
    """Exercise both optional table schemas while leaving core review independent."""
    conn = sqlite3.connect(":memory:")
    today = date(2026, 12, 14)
    conn.create_function("fixture_date", 0, today.isoformat)
    conn.create_function("date_sub", 2, lambda stamp, days: (date.fromisoformat(stamp)-timedelta(days=days)).isoformat())
    conn.create_function("cast_fixture", 1, lambda stamp: stamp)
    query = growth_query("fixture", include_genai=True).replace("current_date()", "fixture_date()").replace("count_if(", "sum(")
    query = re.sub(r"TRY_CAST\(([^()]+) AS DATE\)", r"cast_fixture(\1)", query)
    for name, (stamp, _) in TABLES.items():
        table = name.replace(".", "_")
        query = query.replace("fixture."+name, table)
        conn.execute(f"CREATE TABLE {table} ({stamp} TEXT)")
        conn.execute(f"INSERT INTO {table} VALUES (?)", (today.isoformat(),))
    optional = {
        "retail_genai.agent_interactions": ("created_at", (None, -366, -29, 1)),
        "retail_genai.evaluation_results": ("evaluated_at", (-365, -30, 0)),
    }
    for name, (stamp, offsets) in optional.items():
        table = name.replace(".", "_")
        query = query.replace("fixture."+name, table)
        conn.execute(f"CREATE TABLE {table} ({stamp} TEXT, query TEXT, response_summary TEXT)")
        conn.executemany(f"INSERT INTO {table} VALUES (?, ?, ?)", [
            (None if offset is None else (today+timedelta(days=offset)).isoformat(),
             "PRIVATE_PROMPT_SENTINEL", "PRIVATE_RESPONSE_SENTINEL") for offset in offsets])
    rows = list(conn.execute(query))
    result = summarize(rows, include_genai=True)
    assert set(result) == set(TABLES) | set(optional)
    interactions = result["retail_genai.agent_interactions"]
    assert [interactions[k] for k in ("rows", "undated", "older_than_365d", "recent_30d", "future")] == [4, 1, 1, 1, 1]
    evaluations = result["retail_genai.evaluation_results"]
    assert [evaluations[k] for k in ("rows", "days_30_to_365", "recent_30d", "older_than_365d")] == [3, 2, 1, 0]
    assert "PRIVATE_" not in repr(rows) + repr(result)
    assert "retail_genai" not in growth_query("fixture")
    assert set(summarize(rows[:len(TABLES)])) == set(TABLES)


def test_optional_genai_growth_inventory_requires_complete_evidence():
    core = [[asset, 0, 0, 0, 0, 0, None, None, "2026-12-14"] for asset in TABLES]
    interactions = ["retail_genai.agent_interactions", 0, 0, 0, 0, 0, None, None, "2026-12-14"]
    evaluations = ["retail_genai.evaluation_results", 0, 0, 0, 0, 0, None, None, "2026-12-14"]
    with pytest.raises(ValueError, match="Incomplete"):
        summarize(core + [interactions], include_genai=True)
    with pytest.raises(ValueError, match="duplicate"):
        summarize(core + [interactions, evaluations, evaluations], include_genai=True)
    with pytest.raises(ValueError, match="Unexpected"):
        summarize(core + [interactions, evaluations])
    assert all(row["rows"] == 0 for row in summarize(core + [interactions, evaluations], include_genai=True).values())


@pytest.mark.parametrize("changed", [
    (2**63, 0, 0, 1, 0, "2025-12-10", "2025-12-10", "2025-12-10"),
    (1, 0, 0, 1, 0, "2025-12-09", "2025-12-10", "2025-12-10"),
    (0, 0, 0, 0, 0, None, None, "0001-01-01"),
    (0, 0, 0, 0, 0, None, None, "9999-12-31"),
])
def test_growth_rejects_out_of_contract_counts_and_extrema(changed):
    rows = [[asset, *changed] for asset in TABLES]
    with pytest.raises(ValueError):
        summarize(rows)


@pytest.mark.parametrize("asset", [None, [], {"bad": "metadata"}, 42])
def test_growth_inventory_rejects_malformed_asset_identifiers(asset):
    with pytest.raises(ValueError, match="Unexpected or duplicate growth inventory row"):
        summarize([[asset, 0, 0, 0, 0, 0, None, None, "2026-12-24"]])


def test_growth_inventory_rejects_unbounded_count_text_before_integer_conversion():
    row = [next(iter(TABLES)), "9" * 5000, 0, 0, 0, 0, None, None, "2026-12-24"]
    with pytest.raises(ValueError, match="Invalid growth inventory count"):
        summarize([row])
