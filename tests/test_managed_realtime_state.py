"""Run current-order aggregation against deterministic in-memory event histories."""

from pathlib import Path
import runpy
import sqlite3

import pytest


def test_managed_sales_use_the_same_canonical_order_state_as_available_now():
    root = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
    module = runpy.run_path(str(root / "retail_realtime_sales.py"))
    query = module["managed_minute_query"]()
    with sqlite3.connect(":memory:") as db:
        def assert_true(value, message):
            if not value:
                raise ValueError(message)
            return None

        db.create_function("assert_true", 2, assert_true)
        db.create_function("date_trunc", 2, lambda unit, value: value[:16] + ":00")
        db.execute("""CREATE TABLE orders_silver_stream (
            event_id, order_id, customer_id, store_id, event_time, channel,
            order_total, discount_amount, tax_amount, order_status, source, _pipeline_ingested_at
        )""")
        insert = "INSERT INTO orders_silver_stream VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
        events = [
            ("e1", "o1", "c1", "s1", "2026-12-10 00:01:00", "web", 10, 1, 1, "Completed", "test", 1),
            ("e1", "o1", "c1", "s1", "2026-12-10 00:01:00", "web", 10, 1, 1, "Completed", "test", 2),
            ("e2", "o1", "c1", "s2", "2026-12-10 00:02:00", "store", 20, 2, 1, "Completed", "test", 3),
            ("e3", "o1", "c1", "s2", "2026-12-10 00:02:00", "store", 30, 3, 1, "Completed", "test", 4),
            ("e9", "o1", "c1", "s1", "2026-12-10 00:01:00", "web", 90, 9, 1, "Completed", "test", 5),
            ("e4", "o2", "c2", "s2", "2026-12-10 00:02:00", "store", 15, 2, 1, "Cancelled", "test", 6),
        ]
        db.executemany(insert, events)
        assert db.execute(query).fetchall() == [
            ("2026-12-10 00:02:00", "store", 2, 2, 45, 5, 40, 20, 6),
        ]
        db.execute(insert, (*events[3][:6], 80, *events[3][7:]))
        with pytest.raises(sqlite3.OperationalError, match="user-defined function"):
            db.execute(query).fetchall()
