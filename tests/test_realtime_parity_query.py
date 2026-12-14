"""Exercise the relational parity checks on isolated in-memory fixtures."""

from pathlib import Path
import re
import sqlite3

SQL = Path(__file__).resolve().parents[1] / "sql/check_realtime_parity.sql"


def test_realtime_parity_cannot_certify_missing_inputs_or_different_outputs():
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
