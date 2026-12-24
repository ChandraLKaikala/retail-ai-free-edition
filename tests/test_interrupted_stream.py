"""Generated stream receipts. Tests never call Databricks or edit checkpoints."""

from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark.sql import Row, SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"))
from retail_stream_recovery import reconcile_interrupted_start


GEN, ORIGINAL, REPLAY = "a" * 32, "b" * 32, "c" * 32
ARGS = dict(catalog="demo", interrupted=ORIGINAL, replay=REPLAY, generation=GEN,
            stopped_at=datetime(2020, 1, 1, 0, 1, tzinfo=timezone.utc), termination_reference="INC-1234")


@pytest.mark.parametrize("changes", [
    {"catalog": "demo;delete"}, {"replay": ORIGINAL}, {"generation": "a" * 31},
    {"termination_reference": ""}, {"termination_reference": "   "},
    {"stopped_at": "yesterday"}, {"stopped_at": datetime(2020, 1, 1)},
    {"stopped_at": datetime(2999, 1, 1, tzinfo=timezone.utc)},
    {"apply": "true"}, {"apply": True}, {"apply": True, "reviewed": {}, "exclusive_window": 1},
])
def test_rejects_unreviewed_or_invalid_repairs_before_io(changes):
    session, fs = Mock(), Mock()
    with pytest.raises(ValueError):
        reconcile_interrupted_start(session, fs, **{**ARGS, **changes})
    session.sql.assert_not_called()
    fs.head.assert_not_called()


def test_approval_rechecks_generation_and_exact_evidence():
    session, fs = Mock(), Mock()
    fs.head.return_value = GEN
    session.sql.return_value.limit.return_value.collect.return_value = [Row(start_us=2)]
    preview = reconcile_interrupted_start(session, fs, **ARGS)
    fs.head.side_effect = [GEN, "f" * 32]
    with pytest.raises(RuntimeError, match="changed"):
        reconcile_interrupted_start(session, fs, **ARGS, apply=True, exclusive_window=True, reviewed=preview)
    fs.head.side_effect = None
    with pytest.raises(RuntimeError, match="changed"):
        reconcile_interrupted_start(session, fs, **ARGS, apply=True, exclusive_window=True,
                                    reviewed={**preview, "start_us": 1})
    assert all(c.args[0].strip().startswith("WITH") for c in session.sql.call_args_list)


def fixtures(spark):
    spark.sql(f"""SELECT * FROM VALUES
        ('', '{ORIGINAL}', '{GEN}', 'RUNNING', NULL, NULL, TIMESTAMP '2020-01-01 00:00:00'),
        ('42', '{REPLAY}', '{GEN}', 'SUCCEEDED', 1L, TIMESTAMP '2020-01-01 00:03:00',
         TIMESTAMP '2020-01-01 00:02:00')
        AS a(workflow_run_id, invocation_id, checkpoint_id, status, rows_written, finished_at, started_at)
    """).createOrReplaceTempView("fixture_receipts")
    spark.sql(f"""SELECT '{REPLAY}' run_id, '06_realtime_streaming' notebook,
        'SUCCEEDED' status, 1L rows_written, TIMESTAMP '2020-01-01 00:02:00' start_time,
        TIMESTAMP '2020-01-01 00:02:59' end_time""").createOrReplaceTempView("fixture_summary")
    spark.sql(f"""SELECT '{REPLAY}' invocation_id, 'retail_orders_available_now' stream_name,
        '{GEN}' checkpoint_id, 'SUCCEEDED' status, 0L microbatch_id, 1L bronze_rows"""
              ).createOrReplaceTempView("fixture_metrics")


def test_recovery_eligibility_uses_actual_spark_query(tmp_path):
    spark = (SparkSession.builder.master("local[1]").appName("retail-repair")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.warehouse.dir", str(tmp_path)).getOrCreate())
    try:
        fixtures(spark)
        def check(receipts="SELECT * FROM fixture_receipts", summary="SELECT * FROM fixture_summary",
                  metrics="SELECT * FROM fixture_metrics", **extra):
            def sql(query, args):
                assert query.strip().startswith("WITH")
                query = (query.replace("demo.retail_monitoring.stream_executions", f"({receipts})")
                         .replace("demo.retail_monitoring.pipeline_runs", f"({summary})")
                         .replace("demo.retail_monitoring.streaming_metrics", f"({metrics})"))
                return spark.sql(query, args=args)
            return reconcile_interrupted_start(SimpleNamespace(sql=sql), SimpleNamespace(head=lambda *_: GEN),
                                                **{**ARGS, **extra})
        assert check()["replay_rows"] == 1
        assert check(summary="SELECT run_id, notebook, status, rows_written, "
                             "TIMESTAMP '2020-01-01 00:01:30' start_time, end_time FROM fixture_summary")["replay_rows"] == 1
        legacy = f"""SELECT '41', repeat('f', 32), '{GEN}', 'SUCCEEDED', 0L,
                    TIMESTAMP '2019-12-31 23:59:59', CAST(NULL AS TIMESTAMP)"""
        historical = """SELECT repeat('f', 32), '06_realtime_streaming', 'SUCCEEDED', 0L,
                    TIMESTAMP '2019-12-31 23:59:57', TIMESTAMP '2019-12-31 23:59:58'"""

        def earlier(receipt=legacy, evidence=historical, batches=""):
            return check(receipts="SELECT * FROM fixture_receipts UNION ALL " + receipt,
                         summary="SELECT * FROM fixture_summary" + (" UNION ALL " + evidence if evidence else ""),
                         metrics="SELECT * FROM fixture_metrics" + batches)

        assert earlier()["replay_rows"] == 1
        earlier_batch = """ UNION ALL SELECT repeat('f', 32), stream_name, checkpoint_id, status,
                                     microbatch_id, bronze_rows FROM fixture_metrics"""
        nonempty = (legacy.replace("0L", "1L"), historical.replace("0L", "1L"))
        assert earlier(*nonempty, batches=earlier_batch)["replay_rows"] == 1
        with pytest.raises(RuntimeError, match="No unique"):
            earlier(*nonempty)
        with pytest.raises(RuntimeError, match="No unique"):
            earlier(batches=earlier_batch.replace("status,", "'FAILED',"))
        for receipt in [legacy.replace("'41'", "'42'"), legacy.replace("'41'", "''"),
                        legacy.replace("'SUCCEEDED'", "'FAILED'"), legacy.replace("0L", "NULL"),
                        legacy.replace("2019-12-31 23:59:59", "2020-01-01 00:00:00"),
                        legacy.replace("TIMESTAMP '2019-12-31 23:59:59'", "NULL"),
                        legacy + " UNION ALL " + legacy]:
            with pytest.raises(RuntimeError, match="No unique"):
                earlier(receipt)
        for evidence in ["", historical + " UNION ALL " + historical,
                         historical.replace("0L", "1L"), historical.replace("23:59:57", "23:59:59"),
                         historical.replace("2019-12-31 23:59:58", "2020-01-01 00:00:00")]:
            with pytest.raises(RuntimeError, match="No unique"):
                earlier(evidence=evidence)
        with pytest.raises(RuntimeError):
            check(stopped_at=datetime(2020, 1, 1, 0, 4, tzinfo=timezone.utc))
        for invalid in (
            # A newer failed attempt of the same workflow is invisible if the
            # generation is filtered before ranking workflow retries.
            dict(receipts="SELECT * FROM fixture_receipts UNION ALL SELECT '42', repeat('d', 32), "
                          "repeat('e', 32), 'FAILED', NULL, NULL, TIMESTAMP '2020-01-01 00:04:00'"),
            dict(receipts="SELECT * FROM fixture_receipts UNION ALL SELECT * FROM fixture_receipts"),
            dict(receipts="SELECT '42' workflow_run_id, invocation_id, checkpoint_id, status, rows_written, "
                          "finished_at, started_at FROM fixture_receipts"),
            dict(receipts="SELECT * FROM fixture_receipts UNION ALL SELECT '', repeat('f', 32), checkpoint_id, "
                          "status, rows_written, finished_at, started_at FROM fixture_receipts WHERE status='RUNNING'"),
            dict(receipts="SELECT * FROM fixture_receipts UNION ALL SELECT '43', repeat('f', 32), checkpoint_id, "
                          "'FAILED', rows_written, finished_at, started_at FROM fixture_receipts WHERE status='SUCCEEDED'"),
            dict(summary="SELECT run_id, notebook, status, rows_written, "
                         "TIMESTAMP '2020-01-01 00:02:01' start_time, end_time FROM fixture_summary"),
            dict(summary="SELECT run_id, notebook, status, rows_written, start_time, "
                         "TIMESTAMP '2020-01-01 00:04:00' end_time FROM fixture_summary"),
            dict(summary="SELECT run_id, notebook, status, rows_written, start_time, "
                         "CAST(NULL AS TIMESTAMP) end_time FROM fixture_summary"),
            dict(summary="SELECT * FROM fixture_summary UNION ALL SELECT * FROM fixture_summary"),
            dict(summary="SELECT run_id, notebook, 'FAILED' status, rows_written, start_time, end_time FROM fixture_summary"),
            dict(metrics="SELECT * FROM fixture_metrics WHERE FALSE"),
            dict(metrics=f"SELECT * FROM fixture_metrics UNION ALL SELECT '{ORIGINAL}', stream_name, "
                         "checkpoint_id, status, microbatch_id, bronze_rows FROM fixture_metrics"),
        ):
            with pytest.raises(RuntimeError, match="No unique"):
                check(**invalid)
    finally:
        spark.stop()

@pytest.mark.parametrize("copies,confirmed", [(1, 1), (1, 0), (2, 1)])
def test_apply_requires_one_confirmed_terminal_readback(copies, confirmed):
    session, fs = Mock(), Mock()
    fs.head.return_value = GEN
    row = Row(start_us=1, workflow_run_id="42", replay_start_us=3, end_us=5, replay_rows=1)
    session.sql.return_value.limit.return_value.collect.return_value = [row]
    session.sql.return_value.first.return_value = Row(copies=copies, confirmed=confirmed)
    preview = reconcile_interrupted_start(session, fs, **ARGS)
    approval = dict(**ARGS, apply=True, reviewed=preview, exclusive_window=True)
    if copies == confirmed == 1:
        result = reconcile_interrupted_start(session, fs, **approval)
        assert result == dict(preview, status="ABANDONED")
    else:
        with pytest.raises(RuntimeError, match="Unconfirmed"):
            reconcile_interrupted_start(session, fs, **approval)
    assert session.sql.call_count == 4
    assert session.sql.call_args_list[2].kwargs["args"]["stopped"] == ARGS["stopped_at"]
