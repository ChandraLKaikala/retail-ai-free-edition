"""Actual local Spark v2 semantics; no native Databricks/Delta claims."""

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"))
from retail_realtime_sales import candidate_frames, candidate_minute_metrics, incremental_candidate_frames
from retail_stream_reconciliation import compare_candidate_histories, closed_window, source_pin
from retail_candidate_materialization import frame_content_evidence


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]").appName("retail-stream-v2-regression")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("stream-v2"))).getOrCreate())
    yield session
    session.stop()


SCHEMA = ("event_id string, order_id string, customer_id string, store_id string, event_time timestamp, "
          "channel string, order_total string, discount_amount string, tax_amount string, status string, source string")
COLUMNS = [value.split()[0] for value in SCHEMA.split(", ")]


def event(**changes):
    # Spark interprets naive Python datetimes in the driver timezone before it
    # applies the SQL session timezone. Fixtures must use the UTC window clock.
    row = dict(event_id="e1", order_id="o1", customer_id="c1", store_id="s1",
               event_time=datetime(2026, 12, 14, 12, 0, 10, tzinfo=timezone.utc), channel="web", order_total="30",
               discount_amount="3", tax_amount="2.16", status="Completed", source="synthetic-fixture")
    row.update(changes)
    return tuple(row[name] for name in COLUMNS)


def frame(spark, *rows):
    return spark.createDataFrame(list(rows), SCHEMA)


def test_fixture_instant_belongs_to_the_utc_comparison_window():
    instant = event()[COLUMNS.index("event_time")]
    assert instant.tzinfo is timezone.utc and START <= instant < END


def test_stream_candidate_average_matches_exact_recognized_order_mean(spark):
    # The same ratio definition is used by both raw-history adapters through
    # candidate_minute_metrics. Existing tests separately prove latest-state
    # selection, cancellation, duplicate handling and retained-history parity.
    state = spark.range(19999).selectExpr(
        "TIMESTAMP '2026-12-14 12:00:10' event_time", "'web' channel", "'c' customer_id",
        "'Completed' status", 'TRUE recognized_order',
        "CAST(CASE WHEN id < 10000 THEN '1.00' ELSE '1.01' END AS DECIMAL(12,2)) pre_refund_revenue",
        "CAST(CASE WHEN id < 10000 THEN '1.00' ELSE '1.01' END AS DECIMAL(12,2)) recognized_gross_sales",
        'CAST(0 AS DECIMAL(12,2)) recognized_discounts', 'CAST(0 AS DECIMAL(12,2)) recognized_taxes')
    output = candidate_minute_metrics(state)
    row = output.first()
    assert row.recognized_order_count == 19999
    assert row.pre_refund_revenue == Decimal('20098.99')
    assert row.avg_pre_refund_order_value == Decimal('1.00')
    assert output.schema['avg_pre_refund_order_value'].dataType.simpleString() == 'decimal(22,2)'


def test_cancellation_removes_money_and_recognized_customers(spark):
    events = frame(spark, event(), event(event_id="e2", order_id="o2", customer_id="c2", status="Cancelled",
                                        order_total="15", discount_amount="2"))
    outputs, profile = candidate_frames(events)
    metric = outputs["minute_metrics"].first().asDict()
    assert metric["pre_refund_revenue"] == Decimal("27.00")
    assert metric["gross_sales"] == Decimal("30.00") and metric["discounts"] == Decimal("3.00")
    assert metric["taxes"] == Decimal("2.16") and metric["avg_pre_refund_order_value"] == Decimal("27.00")
    assert (metric["order_attempt_count"], metric["recognized_order_count"], metric["cancelled_order_count"]) == (2, 1, 1)
    assert (metric["order_attempt_customer_count"], metric["recognized_customer_count"]) == (2, 1)
    assert profile["input_rows"] == 2 and profile["exact_duplicate_rows"] == 0
    assert outputs["minute_metrics"].schema["pre_refund_revenue"].dataType.simpleString() == "decimal(22,2)"


def test_non_cancelled_statuses_are_explicitly_pre_refund_and_all_cancelled_aov_is_null(spark):
    rows = [event(event_id=f"e{i}", order_id=f"o{i}", status=status)
            for i, status in enumerate(("Processing", "Shipped", "Completed", "Returned", "Cancelled"))]
    outputs, _ = candidate_frames(frame(spark, *rows))
    metric = outputs["minute_metrics"].first().asDict()
    assert metric["recognized_order_count"] == 4 and metric["returned_order_count"] == 1
    assert metric["pre_refund_revenue"] == Decimal("108.00")
    assert "pre-refund" in metric["revenue_basis"] and metric["recognized_customer_count"] == 1
    cancelled, _ = candidate_frames(frame(spark, rows[-1]))
    empty_recognized = cancelled["minute_metrics"].first().asDict()
    assert empty_recognized["pre_refund_revenue"] == Decimal("0.00")
    assert empty_recognized["gross_sales"] == Decimal("0.00")
    assert empty_recognized["discounts"] == Decimal("0.00")
    assert empty_recognized["avg_pre_refund_order_value"] is None
    assert empty_recognized["order_attempt_count"] == 1 and empty_recognized["recognized_customer_count"] == 0


def test_exact_cents_and_large_aggregate_preserve_decimal(spark):
    rows = [event(order_total="3.335", discount_amount="0.335", tax_amount="0.005"),
            event(event_id="e2", order_id="o2", order_total="9999999999.99", discount_amount="0", tax_amount="0")]
    outputs, profile = candidate_frames(frame(spark, *rows))
    metric = outputs["minute_metrics"].first()
    assert metric.pre_refund_revenue == Decimal("10000000002.99")
    assert metric.gross_sales == Decimal("10000000003.33") and metric.discounts == Decimal("0.34")
    assert metric.avg_pre_refund_order_value == Decimal("5000000001.50")
    assert profile["order_total_rounded_rows"] == 1 and profile["tax_amount_rounded_rows"] == 1


@pytest.mark.parametrize("changes", [
    {"status": None}, {"status": "Unknown"}, {"status": " cancelled "},
    {"event_id": ""}, {"customer_id": None}, {"store_id": " "}, {"event_time": None},
    {"channel": "phone"}, {"source": ""}, {"order_total": None}, {"order_total": "-1"},
    {"order_total": "NaN"}, {"order_total": "Infinity"}, {"order_total": "10000000000.00"},
    {"order_total": "0.004"}, {"order_total": "1.0000000000000000001"},
    {"discount_amount": "30.001"}, {"discount_amount": "-0.01"}, {"tax_amount": "-1"},
])
def test_invalid_business_payloads_block_candidate(spark, changes):
    with pytest.raises(ValueError, match="rejected input counts"):
        candidate_frames(frame(spark, event(**changes)))


def test_conflicting_event_identity_and_ambiguous_latest_time_fail(spark):
    with pytest.raises(ValueError, match="Conflicting payloads"):
        candidate_frames(frame(spark, event(), event(order_total="40")))
    with pytest.raises(ValueError, match="Ambiguous latest"):
        candidate_frames(frame(spark, event(), event(event_id="e2", status="Cancelled")))
    duplicate, profile = candidate_frames(frame(spark, event(), event(), event(event_id="e2")))
    assert profile["exact_duplicate_rows"] == 1 and duplicate["order_state"].first().event_id == "e2"
    assert duplicate["minute_metrics"].first().order_attempt_count == 1


def test_revised_status_late_events_and_retries_equal_full_history(spark):
    before = [event(), event(event_id="e2", order_id="o2", customer_id="c2")]
    updates = [event(event_id="e3", status="Cancelled", channel="mobile", event_time=datetime(2026, 12, 14, 12, 2, tzinfo=timezone.utc)),
               event(event_id="e4", order_id="o2", customer_id="c2", status="Returned", event_time=datetime(2026, 12, 14, 12, 3, tzinfo=timezone.utc)),
               event(event_id="late", order_total="500", event_time=datetime(2026, 12, 14, 11, 58, tzinfo=timezone.utc))]
    previous, _ = candidate_frames(frame(spark, *before))
    history = frame(spark, *before, *updates, updates[0])
    incremental, _ = incremental_candidate_frames(history, frame(spark, *updates), previous["order_state"])
    full, _ = candidate_frames(history)
    for name in incremental:
        assert incremental[name].exceptAll(full[name]).count() == full[name].exceptAll(incremental[name]).count() == 0
    result = {row.channel: row.asDict() for row in incremental["minute_metrics"].collect()}
    assert result["mobile"]["cancelled_order_count"] == 1 and result["mobile"]["pre_refund_revenue"] == Decimal("0.00")
    assert result["web"]["returned_order_count"] == 1 and result["web"]["pre_refund_revenue"] == Decimal("27.00")
    assert all(row["event_minute"].minute in (2, 3) for row in result.values())
    retried, _ = incremental_candidate_frames(history, frame(spark, *updates), incremental["order_state"])
    assert retried["minute_metrics"].exceptAll(full["minute_metrics"]).count() == 0


def test_incremental_missing_change_and_conflicting_late_identity_cannot_publish(spark):
    before = [event(), event(event_id="other", order_id="o2")]
    revision = event(event_id="revision", status="Cancelled", event_time=datetime(2026, 12, 14, 12, 1, tzinfo=timezone.utc))
    previous, _ = candidate_frames(frame(spark, *before))
    with pytest.raises(ValueError, match="differs from full retained-history"):
        incremental_candidate_frames(frame(spark, *before, revision), frame(spark, before[-1]), previous["order_state"])
    with pytest.raises(ValueError, match="not present"):
        incremental_candidate_frames(frame(spark, *before), frame(spark, revision), previous["order_state"])
    with pytest.raises(ValueError, match="Conflicting payloads"):
        incremental_candidate_frames(frame(spark, *before, event(tax_amount="9")), frame(spark, event(tax_amount="9")), previous["order_state"])


START = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
END = datetime(2026, 12, 14, 12, 1, tzinfo=timezone.utc)
AS_OF = datetime(2026, 12, 14, 13, 0, tzinfo=timezone.utc)


def test_available_now_and_lakeflow_adapters_share_history_contract(spark):
    current = event(event_id="later", status="Cancelled", event_time=datetime(2026, 12, 14, 12, 2, tzinfo=timezone.utc))
    available = frame(spark, event(), current).withColumn("_checkpoint_id", F.lit("preserved"))
    managed = frame(spark, event(), current, current).withColumn("_pipeline_ingested_at", F.current_timestamp())
    outputs, evidence = compare_candidate_histories(available, managed, START, END, AS_OF)
    assert outputs["minute_metrics"].first().pre_refund_revenue == Decimal("0.00")
    assert evidence["comparisons"]["window"] == {
        "source_orders": 1, "metric_rows": 0,
        "empty_output_reason": "Latest revisions may move an order outside the selected event-minute interval",
    }
    assert evidence["input_profiles"]["lakeflow"]["exact_duplicate_rows"] == 1


def test_empty_or_different_retained_sources_are_not_parity_evidence(spark):
    with pytest.raises(ValueError, match="NO_SOURCE_EVIDENCE"):
        compare_candidate_histories(frame(spark), frame(spark), START, END, AS_OF)
    with pytest.raises(ValueError, match="INPUT_MISMATCH"):
        compare_candidate_histories(frame(spark, event()), frame(spark, event(order_total="31")), START, END, AS_OF)
    older = event(event_id="older", order_id="outside", event_time=datetime(2026, 12, 13, 12, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match="HISTORY_MISMATCH"):
        compare_candidate_histories(frame(spark, event(), older), frame(spark, event()), START, END, AS_OF)


def test_window_and_source_identifiers_fail_closed():
    assert closed_window(START, END, AS_OF) == (START, END)
    for start, end, as_of in ((START.replace(tzinfo=None), END, AS_OF), (END, START, AS_OF),
                              (START, END.replace(second=1), AS_OF), (START, END, START)):
        with pytest.raises(ValueError):
            closed_window(start, end, as_of)
    for catalog, source, identity, version in (("workspace; DROP TABLE x", "available_now", "bad", 1),
                                               ("workspace", "arbitrary", "bad", 1),
                                               ("workspace", "available_now", "bad", 1),
                                               ("workspace", "available_now", "11111111-1111-1111-1111-111111111111", True)):
        with pytest.raises(ValueError):
            source_pin(catalog, source, identity, version)


def test_actual_content_evidence_binds_nulls_types_values_and_duplicate_multiplicity(spark):
    original = spark.createDataFrame([(None, "1"), ("1", None), ("1", None)], "left string, right string")
    digest = frame_content_evidence(original)
    assert digest == frame_content_evidence(original.orderBy(F.col("left").desc_nulls_last()))
    assert digest["rows"] == 3
    assert digest != frame_content_evidence(original.distinct())
    assert digest != frame_content_evidence(spark.createDataFrame([(None, "1"), ("1", None), ("9", None)], original.schema))
    assert frame_content_evidence(spark.createDataFrame([(1,)], "value int")) != frame_content_evidence(
        spark.createDataFrame([("1",)], "value string"))
    empty = frame_content_evidence(original.limit(0))
    assert empty["rows"] == 0 and empty["sha256"] != digest["sha256"]


def test_content_evidence_rejects_non_utc_and_unreviewed_complex_types(spark):
    source = frame(spark, event())
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
        with pytest.raises(ValueError, match="UTC Spark session"):
            frame_content_evidence(source)
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    with pytest.raises(ValueError, match="complex/unsupported"):
        frame_content_evidence(spark.createDataFrame([({"a": 1},)], "value map<string,int>"))


def test_late_revision_refresh_can_reconcile_nonempty_history_with_empty_event_time_window(spark):
    """A later Delta interval can contain revisions with older event timestamps."""
    earlier = event(event_time=datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc))
    cancelled = event(event_id="late-cancel", status="Cancelled", event_time=datetime(2026, 12, 13, 12, 1, tzinfo=timezone.utc))
    available = frame(spark, earlier, cancelled)
    managed = frame(spark, earlier, cancelled, cancelled)
    with pytest.raises(ValueError, match="NO_SOURCE_EVIDENCE"):
        compare_candidate_histories(available, managed, START, END, AS_OF)
    outputs, evidence = compare_candidate_histories(available, managed, START, END, AS_OF, allow_empty_window=True)
    assert outputs["minute_metrics"].first().pre_refund_revenue == Decimal("0.00")
    assert outputs["minute_metrics"].first().cancelled_order_count == 1
    assert evidence["comparisons"]["window"]["interval_status"] == "NO_SOURCE_EVIDENCE"
    assert evidence["comparisons"]["window"]["source_orders"] == 0
    assert evidence["comparisons"]["order_state"]["equal"] is True
    assert evidence["comparisons"]["minute_metrics"]["equal"] is True


def test_empty_window_refresh_still_rejects_empty_or_divergent_retained_histories(spark):
    with pytest.raises(ValueError, match="empty retained history"):
        compare_candidate_histories(frame(spark), frame(spark), START, END, AS_OF, allow_empty_window=True)
    older = event(event_time=datetime(2026, 12, 13, 12, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match="HISTORY_MISMATCH"):
        compare_candidate_histories(frame(spark, older), frame(spark, event(status="Cancelled", event_time=datetime(2026, 12, 13, 12, tzinfo=timezone.utc))),
                                    START, END, AS_OF, allow_empty_window=True)
    with pytest.raises(ValueError, match="explicit boolean"):
        compare_candidate_histories(frame(spark, older), frame(spark, older), START, END, AS_OF, allow_empty_window="true")
