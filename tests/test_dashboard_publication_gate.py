"""Run the current dashboard's actual SQL against controlled publication states."""

import json
from pathlib import Path
import re
import sqlite3

import pytest


DASHBOARD = Path(__file__).parents[1] / "dashboards/retail_gold_explorer.lvdash.json"
DATASETS = {item["name"]: "".join(item["queryLines"])
            for item in json.loads(DASHBOARD.read_text())["datasets"]}
COMMITTED = ("retail_silver_gold", "pub_1", "PUBLISHED", "v1", "v1", "2026-12-12")


@pytest.mark.parametrize("dataset", ["customer_360", "data_quality_kpi"])
@pytest.mark.parametrize(("markers", "expected_rows"), [
    ([COMMITTED], 1),
    ([], 0),
    ([(*COMMITTED[:2], "TRANSFORMING", *COMMITTED[3:])], 0),
    ([(*COMMITTED[:2], "VERIFYING", *COMMITTED[3:])], 0),
    ([COMMITTED, COMMITTED], 0),
    ([COMMITTED, (*COMMITTED[:2], "VERIFYING", *COMMITTED[3:])], 0),
    ([("other_group", *COMMITTED[1:]), COMMITTED], 1),
    ([(*COMMITTED[:3], "v0", *COMMITTED[4:])], 0),
    ([(*COMMITTED[:-1], None)], 0),
    ([(COMMITTED[0], "   ", *COMMITTED[2:])], 0),
    ([(*COMMITTED[:3], None, None, COMMITTED[-1])], 0),
])
def test_dashboard_requires_exact_committed_curation(dataset, markers, expected_rows):
    statement = DATASETS[dataset]
    columns = re.findall(r"`([a-z_0-9]+)`", statement.split(" FROM ", 1)[0])[1:]
    local_statement = statement.replace("`workspace`.`retail_gold`.", "").replace(
        "`workspace`.`retail_monitoring`.", ""
    )
    with sqlite3.connect(":memory:") as connection:
        connection.execute(f"CREATE TABLE {dataset} ({', '.join(columns)})")
        connection.execute(f"INSERT INTO {dataset} ({columns[0]}) VALUES ('fixture')")
        connection.execute("""CREATE TABLE curation_publication (
            dataset_group TEXT, publication_id TEXT, status TEXT,
            published_version TEXT, candidate_version TEXT, published_at TEXT)""")
        connection.executemany("INSERT INTO curation_publication VALUES (?, ?, ?, ?, ?, ?)", markers)
        assert len(connection.execute(local_statement).fetchall()) == expected_rows
