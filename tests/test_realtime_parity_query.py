"""Exercise the relational parity checks on isolated in-memory fixtures."""

from pathlib import Path
import re
import sqlite3

import pytest

SQL = Path(__file__).resolve().parents[1] / "sql/check_realtime_parity.sql"


@pytest.fixture
def parity():
    statement = SQL.read_text(encoding="utf-8")
    assert "last_minute <= first_minute + INTERVAL 1 DAY" in statement
    # Substitute fixture identifiers and local timestamp handling. The
    # comparison, set differences and classification SQL run unchanged.
    fixture_tables = {
        "retail_bronze.realtime_order_events": "available_bronze",
        "retail_realtime.orders_bronze_stream": "managed_bronze",
        "retail_gold.live_sales_minute": "available_minute",
        "retail_realtime.live_sales_minute_pipeline": "managed_minute",
    }
    for relation, fixture in fixture_tables.items():
        statement = statement.replace(f"IDENTIFIER(:target_catalog || '.{relation}')", fixture)
    statement = re.sub(r"try_cast\((:\w+) AS TIMESTAMP\)", r"\1", statement)
    statement = statement.replace("date_trunc('MINUTE', first_minute)", "first_minute")
    statement = statement.replace("date_trunc('MINUTE', last_minute)", "last_minute")
    statement = statement.replace("first_minute + INTERVAL 1 DAY", "datetime(first_minute, '+1 day')")
    statement = statement.replace("current_timestamp()", ":observed_at")
    params = {"start_minute": "2026-12-10 00:00:00", "end_minute": "2026-12-10 01:00:00",
              "observed_at": "2026-12-10 01:00:00"}
    event = ("e1", "o1", "c1", "store", "2026-12-10 00:01:00", "web", 10, 1, 1, "Completed", "fixture")
    gold = ("2026-12-10 00:01:00", "web", 1, 1, 10, 1, 9, 9)
    zones = {"name": "UTC"}
    with sqlite3.connect(":memory:") as db:
        db.create_function("current_timezone", 0, lambda: zones["name"])
        for side in ("available", "managed"):
            db.execute(f"""CREATE TABLE {side}_bronze (event_id,order_id,customer_id,store_id,event_time,
                       channel,order_total,discount_amount,tax_amount,status,source)""")
            db.execute(f"""CREATE TABLE {side}_minute (event_minute,channel,order_count,unique_customers,
                       gross_sales,discounts,revenue,avg_order_value)""")

        def status(bindings=params):
            return db.execute(statement, bindings).fetchone()[0]

        db.create_function("date_trunc", 2, lambda unit, stamp: stamp[:16] + ":00" if stamp else None)
        yield db, status, zones, params, event, gold


def test_realtime_parity_cannot_certify_missing_inputs_or_different_outputs(parity):
    db, status, zones, params, event, gold = parity
    assert status() == "NO_SOURCE_EVIDENCE"
    zones["name"] = "Etc/UTC"
    assert status() == "NO_SOURCE_EVIDENCE"
    zones["name"] = "America/Chicago"
    assert status() == "INVALID_WINDOW"
    zones["name"] = "UTC"
    assert status({**params, "end_minute": "2026-12-12 00:00:00"}) == "INVALID_WINDOW"
    assert status({**params, "end_minute": "2026-12-10 02:00:00"}) == "INVALID_WINDOW"
    db.execute("INSERT INTO available_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", event)
    assert status() == "INPUT_MISMATCH"
    db.executemany("INSERT INTO managed_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", [event, event])
    assert status() == "NO_OUTPUT_EVIDENCE"
    db.execute("INSERT INTO available_minute VALUES (?,?,?,?,?,?,?,?)", gold)
    assert status() == "OUTPUT_MISMATCH"
    db.execute("INSERT INTO managed_minute VALUES (?,?,?,?,?,?,?,?)", gold)
    assert status() == "MATCH"
    db.execute("INSERT INTO managed_minute VALUES (?,?,?,?,?,?,?,?)", gold)
    assert status() == "OUTPUT_MISMATCH"
    db.execute("INSERT INTO managed_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)",
               ("e2", "o1", "c1", "store", "2026-12-11 00:01:00", "web", 10, 1, 1, "Cancelled", "fixture"))
    assert status() == "INPUT_MISMATCH"
    # Equal sets alone cannot certify an event ID reused for two payloads.
    db.execute("DELETE FROM managed_bronze WHERE event_id='e2'")
    conflict = (*event[:6], 20, *event[7:])
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", conflict)
    assert status() == "INPUT_MISMATCH"


@pytest.fixture
def matching(parity):
    db, status, _, _, event, gold = parity
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", event)
        db.execute(f"INSERT INTO {side}_minute VALUES (?,?,?,?,?,?,?,?)", gold)
    assert status() == "MATCH"
    return db, status, event, gold


@pytest.mark.parametrize("side", ["available", "managed"])
def test_event_id_alias_on_another_order_outside_window(matching, side):
    db, status, event, _ = matching
    revision = ("e2", "o1", "c1", "store", "2026-12-09 00:00:00", *event[5:])
    for stream in ("available", "managed"):
        db.execute(f"INSERT INTO {stream}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", revision)
    external = ("other", "o2", "c1", "store", "2026-12-11 00:00:00", *event[5:])
    db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", external)
    assert status() == "MATCH"
    # Protect all retained identities of selected orders, even prior revisions.
    for identity in ("e1", "e2"):
        db.execute(f"UPDATE {side}_bronze SET event_id=? WHERE order_id='o2'", (identity,))
        assert status() == "INPUT_MISMATCH"


@pytest.mark.parametrize("order", [None, "", " "])
def test_invalid_in_window_order_cannot_vanish_in_cohort_join(matching, order):
    db, status, event, _ = matching
    for side in ("managed", "available"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", ("e2", order, *event[2:]))
        assert status() == "INPUT_MISMATCH"


@pytest.mark.parametrize("event_id", [None, " "])
def test_identical_invalid_ids_are_not_evidence(matching, event_id):
    db, status, _, _ = matching
    for side in ("managed", "available"):
        db.execute(f"UPDATE {side}_bronze SET event_id=?", (event_id,))
    assert status() == "INPUT_MISMATCH"


def test_identical_outputs_must_cover_latest_order_state(matching):
    db, status, event, gold = matching
    # Cancelled orders are still counted in the live v1 streams.
    second = ("e2", "o2", "c1", "store", "2026-12-10 00:19:42", "web", 10, 1, 1, "Cancelled", "fixture")
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", second)
    assert status() == "OUTPUT_MISMATCH"
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_minute VALUES (?,?,?,?,?,?,?,?)", ("2026-12-10 00:19:00", *gold[1:]))
    assert status() == "MATCH"
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)", ("e3", "o3", *event[2:]))
    assert status() == "OUTPUT_MISMATCH"
    for side in ("available", "managed"):
        db.execute(f"UPDATE {side}_minute SET order_count=2, gross_sales=20, discounts=2, revenue=18 "
                   "WHERE event_minute=?", (gold[0],))
    assert status() == "MATCH"
    # A later winning revision leaves the window. Its former key is now stale.
    for side in ("available", "managed"):
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                   ("e4", "o2", "c1", "store", "2026-12-10 01:00:00", *event[5:]))
    assert status() == "OUTPUT_MISMATCH"
    for side in ("available", "managed"):
        db.execute(f"DELETE FROM {side}_minute WHERE event_minute <> ?", (gold[0],))
    assert status() == "MATCH"


def test_equal_time_tie_and_unique_customer_count_follow_v1(matching):
    db, status, event, _ = matching
    for side in ("available", "managed"):
        # Both revisions share the same timestamp, so event ID chooses e9.
        db.execute(f"INSERT INTO {side}_bronze VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                   ("e9", *event[1:5], "store", *event[6:]))
    assert status() == "OUTPUT_MISMATCH"
    for side in ("available", "managed"):
        db.execute(f"UPDATE {side}_minute SET channel='store', unique_customers=2")
    assert status() == "OUTPUT_MISMATCH"
    for side in ("available", "managed"):
        db.execute(f"UPDATE {side}_minute SET unique_customers=1")
    assert status() == "MATCH"
