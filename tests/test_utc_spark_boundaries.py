"""Generated local Spark timezone boundaries; no Databricks or Delta writes."""
import ast
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import sys
import time

import pytest
from pyspark.sql import SparkSession, functions as F

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0, str(NOTEBOOKS))
from retail_stream_reconciliation import compare_candidate_histories
from retail_stream_recovery import COMMITTED_ROWS_SQL


NOW = datetime(2026, 12, 14, 0, 1, tzinfo=timezone.utc)


class FrozenDatetime:
    @staticmethod
    def now(tz=None):
        assert tz is not None, "The production clock must request an explicit timezone"
        return NOW.astimezone(tz)


@contextmanager
def driver_timezone(name):
    before = os.environ.get("TZ")
    os.environ["TZ"] = name
    time.tzset()
    try:
        yield
    finally:
        if before is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = before
        time.tzset()


def production_assignments(filename, names, *, function=None, scope=None):
    """Execute actual clock/lag expressions without notebook writes or widgets."""
    tree = ast.parse((NOTEBOOKS / filename).read_text())
    nodes = tree.body
    if function:
        selected = next(node for node in nodes if isinstance(node, ast.FunctionDef) and node.name == function)
        nodes = list(ast.walk(selected))
    selected = sorted((node for node in nodes if isinstance(node, ast.Assign)
                       and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                       and node.targets[0].id in names), key=lambda node: node.lineno)
    assert {node.targets[0].id for node in selected} == set(names)
    namespace = {"datetime": FrozenDatetime, "timezone": timezone, "COMMITTED_ROWS_SQL": COMMITTED_ROWS_SQL, **(scope or {})}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(NOTEBOOKS / filename), "exec"), namespace)
    return namespace


def production_function(filename, name, namespace):
    node = next(node for node in ast.parse((NOTEBOOKS / filename).read_text()).body
                if isinstance(node, ast.FunctionDef) and node.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(NOTEBOOKS / filename), "exec"), namespace)
    return namespace[name]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]").appName("retail-utc-boundaries")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("utc-warehouse")))
               .getOrCreate())
    yield session
    session.stop()


@pytest.mark.parametrize("driver_zone", ["UTC", "America/Chicago", "Asia/Kolkata"])
def test_production_utc_clocks_survive_dataframe_literal_and_parameter_boundaries(spark, driver_zone):
    with driver_timezone(driver_zone):
        bronze = production_assignments("01_bronze_ingestion.py", {"_bronze_start", "NOW"})
        quality = production_assignments("03_data_quality_checks.py", {"NOW"})
        stream = production_assignments("06_realtime_streaming.py", {"_stream_start"})
        clocks = [bronze["NOW"], quality["NOW"], stream["_stream_start"]]
        expected = int(NOW.timestamp())
        assert bronze["NOW"].date() == NOW.date()  # Still the UTC business date in every driver zone.
        stored = spark.createDataFrame([tuple(clocks)], "bronze timestamp, quality timestamp, stream timestamp")
        assert tuple(stored.select(*[F.unix_timestamp(name) for name in stored.columns]).first()) == (expected,) * 3
        literal = spark.range(1).select(*[F.unix_timestamp(F.lit(value)) for value in clocks]).first()
        assert tuple(literal) == (expected,) * 3
        bound = spark.sql("SELECT unix_timestamp(:bronze), unix_timestamp(:quality), unix_timestamp(:stream)",
                          args=dict(zip(("bronze", "quality", "stream"), clocks))).first()
        assert tuple(bound) == (expected,) * 3
        # Notebook02 uses an explicit SQL string literal under the UTC session,
        # which is already correct and does not require a source change.
        silver = production_assignments("02_silver_gold_pipeline.py", {"_silver_start"})["_silver_start"]
        assert spark.sql(f"SELECT unix_timestamp(TIMESTAMP('{silver}'))").first()[0] == expected


class ReadOnlyMergeProjection:
    """Execute only the actual helper's USING SELECT and its real SQL arguments."""
    def __init__(self, spark):
        self.spark = spark
        self.frame = None

    def sql(self, query, *, args):
        assert query.lstrip().startswith("MERGE INTO")
        match = re.search(r"USING\s*\((.*?)\)\s*(?:AS\s+)?(?:source|s)\b", query, re.S)
        assert match is not None
        self.frame = self.spark.sql(match.group(1), args=args)
        return self.frame


@pytest.mark.parametrize("driver_zone", ["UTC", "America/Chicago", "Asia/Kolkata"])
def test_actual_stream_metrics_and_summary_preserve_instants_and_collected_event_lag(spark, driver_zone):
    with driver_timezone(driver_zone):
        # Execute the actual stats aggregate on an engine-created event. A
        # naive Python event fixture could shift together with the bad clock.
        classified = spark.sql("""SELECT 'e1' event_id, TIMESTAMP('2026-12-14 00:00:00') event_time,
            CAST(NULL AS STRING) _rejection_reason, CAST(NULL AS STRING) _corrupt_record,
            'generated.json' _landing_file""")
        values = production_assignments("06_realtime_streaming.py", {"started_at", "finished_at", "lag", "counters", "stats"},
                                        function="process_microbatch", scope={"classified": classified, "F": F})
        assert values["lag"] == 60.0
        projection = ReadOnlyMergeProjection(spark)
        namespace = {"CAT": "generated", "RUN_ID": "generated-run", "STREAM_NAME": "generated-stream",
                     "CHECKPOINT_ID": "generated-checkpoint", "time": time}
        write_metrics = production_function("06_realtime_streaming.py", "write_metrics", namespace)
        write_metrics(projection, 0, values["counters"], values["started_at"], time.perf_counter(),
                      values["lag"], "SUCCEEDED", "")
        metrics = projection.frame.select(F.unix_timestamp("batch_started_at"), "event_lag_seconds").first()
        assert tuple(metrics) == (int(NOW.timestamp()), 60.0)
        summary_scope = {**namespace, "spark": projection, "datetime": FrozenDatetime, "timezone": timezone,
                         "_stream_start": values["started_at"], "PROJECT_VERSION": "fixture"}
        write_summary = production_function("06_realtime_streaming.py", "write_stream_summary", summary_scope)
        write_summary("SUCCEEDED", 0)
        summary = projection.frame.select(F.unix_timestamp("start_time"), F.unix_timestamp("end_time")).first()
        assert tuple(summary) == (int(NOW.timestamp()),) * 2


def test_actual_reconciliation_uses_the_requested_utc_window_with_a_non_utc_driver(spark):
    with driver_timezone("Asia/Kolkata"):
        history = spark.sql("""SELECT 'e1' event_id, 'o1' order_id, 'c1' customer_id, 's1' store_id,
            TIMESTAMP('2026-12-14 00:00:10') event_time, 'web' channel, '30' order_total,
            '3' discount_amount, '2.16' tax_amount, 'Completed' status, 'synthetic-fixture' source""")
        start = NOW - timedelta(minutes=1)
        _, evidence = compare_candidate_histories(history, history, start, NOW, NOW + timedelta(hours=1))
        assert evidence["comparisons"]["window"]["source_orders"] == 1
        assert evidence["comparisons"]["window"]["metric_rows"] == 1


@pytest.mark.parametrize("driver_zone", ["UTC", "America/Chicago", "Asia/Kolkata"])
def test_stream_receipt_window_survives_collection_in_driver_timezone(spark, driver_zone):
    from pyspark.sql import Row
    from retail_stream_policy import verified_stream_attempt

    # Replay the production query and collector with a synthetic SQL input.
    # Spark creates these instants independently of the Python driver timezone.
    sql = """SELECT 'job' workflow_run_id, repeat('a',32) invocation_id, 'SUCCEEDED' status,
        repeat('b',32) checkpoint_id, TIMESTAMP '2026-12-14 00:00:10' started_at,
        TIMESTAMP '2026-12-14 00:01:00' finished_at, 1 rows_written"""
    spark.sql(sql + """ UNION ALL SELECT 'job', repeat('c',32), 'SUCCEEDED', repeat('b',32),
        TIMESTAMP '2026-12-13 00:00:10', TIMESTAMP '2026-12-13 00:01:00', 1"""
              ).createOrReplaceTempView("test_stream_receipts")
    summaries = """SELECT invocation_id run_id, '06_realtime_streaming' notebook,
                   status, rows_written, started_at start_time, finished_at end_time FROM test_stream_receipts"""
    spark.sql(summaries).createOrReplaceTempView("test_stream_summaries")
    metrics = """SELECT invocation_id, 'retail_orders_available_now' stream_name, checkpoint_id,
                    status, 0L microbatch_id, rows_written bronze_rows FROM test_stream_receipts"""
    spark.sql(metrics).createOrReplaceTempView("test_stream_metrics")

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.stream_executions",
                                           "test_stream_receipts").replace(
                "demo.retail_monitoring.pipeline_runs", "test_stream_summaries").replace(
                "demo.retail_monitoring.streaming_metrics", "test_stream_metrics"), args=args)

    source = (NOTEBOOKS / "07_runtime_validation.py").read_text()
    nodes = sorted((node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Assign)
                    and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "attempts"),
                   key=lambda node: node.lineno)
    scope = {"spark": Session(), "workflow_id": "job", "CAT": "demo", "datetime": datetime, "Row": Row,
             "generation": "b" * 32, "COMMITTED_ROWS_SQL": COMMITTED_ROWS_SQL}
    with driver_timezone(driver_zone):
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "stream_validation", "exec"), scope)
        attempts = scope["attempts"]
        assert verified_stream_attempt(attempts, "b" * 32, now=NOW)
        assert not verified_stream_attempt(attempts, "b" * 32, now=NOW - timedelta(microseconds=1))

    if driver_zone == "UTC":
        # Neither a third receipt nor a different workflow can reuse the latest
        # invocation ID, even if the bounded readback returns two clean rows.
        original = spark.table("test_stream_receipts")
        for other_workflow, other_id, started_at in (
            ("job", "a", "TIMESTAMP '2020-01-01'"),
            ("other", "a", "TIMESTAMP '2020-01-01'"),
            ("job", "d", "NULL"),
        ):
            extra = spark.sql(f"""SELECT '{other_workflow}', repeat('{other_id}',32),
                'FAILED', repeat('f',32), {started_at}, NULL, NULL""")
            original.union(extra).createOrReplaceTempView("test_stream_receipts")
            exec(compile(ast.Module(body=nodes, type_ignores=[]), "stream_validation", "exec"), scope)
            assert len(scope["attempts"]) == 2
            assert not verified_stream_attempt(scope["attempts"], "b" * 32, now=NOW)
        original.createOrReplaceTempView("test_stream_receipts")

    # Keep the older success fully certified to catch accidental fallback.
    if driver_zone == "UTC":
        for bad in (summaries + " WHERE invocation_id <> repeat('a',32)",
                    summaries + " UNION ALL " + summaries + " WHERE invocation_id = repeat('a',32)",
                    summaries.replace("status,", "IF(invocation_id = repeat('a',32), 'FAILED', status) status,"),
                    summaries.replace("rows_written", "IF(invocation_id = repeat('a',32), 9, 1) rows_written"),
                    summaries.replace("started_at start_time", "finished_at start_time"),
                    summaries.replace("finished_at end_time", "CAST(NULL AS TIMESTAMP) end_time")):
            spark.sql(bad).createOrReplaceTempView("test_stream_summaries")
            exec(compile(ast.Module(body=nodes, type_ignores=[]), "stream_validation", "exec"), scope)
            assert len(scope["attempts"]) == 2
            assert not verified_stream_attempt(scope["attempts"], "b" * 32, now=NOW)


def test_runtime_current_receipt_requires_commit_evidence(spark):
    from pyspark.sql import Row
    from retail_stream_policy import verified_stream_attempt

    # The older invocation always has valid metrics. It must not certify a new
    # nonempty attempt, even when that attempt and its monitor summary agree.
    generation = "b" * 32
    stream = "retail_orders_available_now"
    current = ("a" * 32, stream, generation, "SUCCEEDED", 7, 3)
    older = ("c" * 32, stream, generation, "SUCCEEDED", 6, 3)
    fixture = """(SELECT * FROM VALUES
        ('42', repeat('c',32), 'SUCCEEDED', repeat('b',32), TIMESTAMP '2026-12-13 00:00:10',
         TIMESTAMP '2026-12-13 00:01:00', 3),
        ('42', repeat('a',32), 'SUCCEEDED', repeat('b',32), TIMESTAMP '2026-12-14 00:00:10',
         TIMESTAMP '2026-12-14 00:01:00', {rows})
        AS t(workflow_run_id,invocation_id,status,checkpoint_id,started_at,finished_at,rows_written))"""
    summaries = """(SELECT invocation_id run_id,'06_realtime_streaming' notebook, status, rows_written,
                    started_at start_time, finished_at end_time FROM test_current_receipts)"""

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.stream_executions", "test_current_receipts")
                             .replace("demo.retail_monitoring.pipeline_runs", summaries)
                             .replace("demo.retail_monitoring.streaming_metrics", "test_current_metrics"), args=args)

    tree = ast.parse((NOTEBOOKS / "07_runtime_validation.py").read_text())
    nodes = sorted((n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                    and getattr(n.targets[0], "id", None) == "attempts"), key=lambda n: n.lineno)
    code = compile(ast.Module(body=nodes, type_ignores=[]), "stream_validation", "exec")

    def accepted(written, *metrics):
        spark.sql("SELECT * FROM " + fixture.format(rows=written)).createOrReplaceTempView("test_current_receipts")
        spark.createDataFrame([older, *metrics], "invocation_id string, stream_name string, checkpoint_id string, "
                              "status string, microbatch_id long, bronze_rows long"
                              ).createOrReplaceTempView("test_current_metrics")
        scope = dict(spark=Session(), CAT="demo", workflow_id="42", datetime=datetime, Row=Row,
                     generation=generation, COMMITTED_ROWS_SQL=COMMITTED_ROWS_SQL)
        exec(code, scope)
        return verified_stream_attempt(scope["attempts"], generation, now=NOW)

    assert accepted(3, current)
    assert accepted(0)
    assert not accepted(3)
    assert not accepted(2, current)
    assert not accepted(6, current, current)
    assert not accepted(0, (current[0], stream, generation, "FAILED", 7, 0))
    assert not accepted(0, (current[0], stream, generation, "SUCCEEDED", 7, None))
    assert not accepted(3, (current[0], stream, "f" * 32, "SUCCEEDED", 7, 3))


EMPTY_METRICS = """(SELECT '' invocation_id, '' stream_name, '' checkpoint_id,
                    '' status, 0L microbatch_id, 0L bronze_rows WHERE FALSE)"""


def test_maintenance_matches_replay_metrics_even_when_terminal_receipts_agree(spark):
    generation, other = "b" * 32, "c" * 32
    stream = "retail_orders_available_now"
    base = datetime(2020, 1, 1, tzinfo=timezone.utc)
    attempts, metrics = [], []
    # Only the first workflow has both a nonempty replay and supporting evidence.
    # All summaries agree with their corresponding terminal execution.
    for i in range(8):
        original, replay = f"{2*i:032x}", f"{2*i+1:032x}"
        expected = 0 if i in {3, 4, 5} else 2
        attempts.extend([(str(i+1), original, generation, "RUNNING", base, None, None),
                         (str(i+1), replay, generation, "SUCCEEDED", base + timedelta(seconds=1),
                          base + timedelta(seconds=2), expected)])
        if i != 7:
            metrics.append((replay, stream, other if i == 5 else generation,
                            "FAILED" if i == 4 else "SUCCEEDED", 1, {1: 1, 2: 3, 3: None, 6: -1}.get(i, expected)))
        if i == 1:
            metrics.append(metrics[-1])
    spark.createDataFrame(attempts, "workflow_run_id string, invocation_id string, checkpoint_id string, "
                          "status string, started_at timestamp, finished_at timestamp, rows_written long"
                          ).createOrReplaceTempView("replay_attempts")
    spark.createDataFrame(metrics, "invocation_id string, stream_name string, checkpoint_id string, "
                          "status string, microbatch_id long, bronze_rows long").createOrReplaceTempView("replay_batches")
    summaries = """(SELECT invocation_id run_id, '06_realtime_streaming' notebook, status, rows_written,
                    started_at start_time, finished_at end_time FROM replay_attempts WHERE status='SUCCEEDED')"""

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.stream_executions", "replay_attempts")
                             .replace("demo.retail_monitoring.pipeline_runs", summaries)
                             .replace("demo.retail_monitoring.streaming_metrics", "replay_batches"), args=args)

    result = production_assignments("09_maintenance.py", {"active_attempts"},
                                    scope={"spark": Session(), "CAT": "demo", "generation": generation},
                                    function="streaming_recovery_eligible")
    assert result["active_attempts"] == 7


def test_maintenance_requires_one_valid_distinct_retry_to_clear_running_attempt(spark):
    # Each workflow has a stalled attempt. Only workflow 1 has an unambiguous
    # later success. An interactive attempt has no workflow to certify a retry.
    base = datetime(2020, 1, 1, tzinfo=timezone.utc)
    t1, t2 = base + timedelta(seconds=1), base + timedelta(seconds=2)
    generation = "b" * 32
    data = []
    for i, workflow in enumerate(("1", "2", "3", "4", "5", "6", "7", "", "9", "10", "11", "12")):
        original, retry = f"{i*2:032x}", f"{i*2+1:032x}"
        data.append((workflow, original, generation, "RUNNING", base, None, None))
        outcome = (workflow, original if workflow == "2" else retry, generation, "SUCCEEDED",
                   base if workflow == "10" else t1,
                   {"3": None, "4": base, "5": datetime(2199, 1, 1, tzinfo=timezone.utc)}.get(workflow, t2),
                   {"6": -1, "7": None}.get(workflow, 0))
        data.append(outcome)
        if workflow == "9":
            data.append(outcome)
        if workflow in {"11", "12"}:
            data.append((workflow, "f" * 31 + workflow[-1], generation,
                         "FAILED" if workflow == "11" else "SUCCEEDED",
                         t2 if workflow == "11" else t1, t2, 0))
    spark.createDataFrame(data, "workflow_run_id string, invocation_id string, checkpoint_id string, "
                          "status string, started_at timestamp, finished_at timestamp, rows_written long"
                          ).createOrReplaceTempView("test_maintenance_receipts")
    summaries = """SELECT invocation_id run_id, '06_realtime_streaming' notebook, status, rows_written,
                   started_at start_time, finished_at end_time FROM test_maintenance_receipts WHERE status = 'SUCCEEDED'"""
    spark.sql(summaries).createOrReplaceTempView("test_stream_summaries")

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.stream_executions",
                                           "test_maintenance_receipts").replace(
                "demo.retail_monitoring.pipeline_runs", "test_stream_summaries").replace(
                "demo.retail_monitoring.streaming_metrics", EMPTY_METRICS), args=args)

    result = production_assignments("09_maintenance.py", {"active_attempts"},
                                    scope={"spark": Session(), "CAT": "demo", "generation": generation},
                                    function="streaming_recovery_eligible")
    assert result["active_attempts"] == 11
    # A valid retry must clear its own attempt, even if no rows were written.
    spark.table("test_maintenance_receipts").where("workflow_run_id = '1'").createOrReplaceTempView(
        "test_maintenance_receipts")
    result = production_assignments("09_maintenance.py", {"active_attempts"},
                                    scope={"spark": Session(), "CAT": "demo", "generation": generation},
                                    function="streaming_recovery_eligible")
    assert result["active_attempts"] == 0

    for invalid in (summaries + " AND FALSE", summaries + " UNION ALL " + summaries,
                    summaries.replace("06_realtime_streaming", "other"),
                    summaries.replace("status,", "'FAILED' status,"),
                    summaries.replace("rows_written", "3 rows_written"),
                    summaries.replace("started_at start_time", "finished_at start_time"),
                    summaries.replace("finished_at end_time", "CAST(NULL AS TIMESTAMP) end_time"),
                    summaries.replace("finished_at end_time", "TIMESTAMP '2199-01-01' end_time")):
        spark.sql(invalid).createOrReplaceTempView("test_stream_summaries")
        result = production_assignments("09_maintenance.py", {"active_attempts"},
                                        scope={"spark": Session(), "CAT": "demo", "generation": generation},
                                        function="streaming_recovery_eligible")
        assert result["active_attempts"] == 1


def test_maintenance_checks_retry_identity_before_checkpoint_filtering(spark):
    base = datetime(2020, 1, 1, tzinfo=timezone.utc)
    t1, t2 = base + timedelta(seconds=1), base + timedelta(seconds=2)
    gen, other = "a" * 32, "b" * 32
    rows, summaries = [], []
    for i in range(1, 8):
        workflow = str(i) if i < 7 else str(2**63)
        start, replay, extra = (f"{i*3+j:032x}" for j in range(3))
        rows.append((workflow, start, gen, "RUNNING", base, None, None))
        rows.append((workflow, replay, gen, "SUCCEEDED", t1, t2, 0))
        summaries.append((replay, "06_realtime_streaming", "SUCCEEDED", 0, base, t2))
        if i == 1:  # reused manual/scheduled receipt ID across checkpoints
            rows.append(("other", start, other, "FAILED", base, t1, None))
        elif i == 2:
            rows.append(("other", replay, other, "FAILED", base, t1, None))
        elif i == 3:  # newer failure on another generation
            rows.append((workflow, extra, other, "FAILED", t2, t2, None))
        elif i == 4:  # impossible to establish latest workflow attempt
            rows.append((workflow, extra, gen, "FAILED", None, None, None))
        elif i == 5:  # contradictory original receipt
            rows[-2] = (workflow, start, gen, "RUNNING", base, t1, 0)
        elif i == 6:  # an unrelated workflow and generation cannot block a valid retry
            rows.append(("other", extra, other, "RUNNING", t2, None, None))
    spark.createDataFrame(rows, "workflow_run_id string, invocation_id string, checkpoint_id string, "
                          "status string, started_at timestamp, finished_at timestamp, rows_written long"
                          ).createOrReplaceTempView("retry_evidence")
    spark.createDataFrame(summaries, "run_id string, notebook string, status string, rows_written long, "
                          "start_time timestamp, end_time timestamp"
                          ).createOrReplaceTempView("retry_summaries")

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.stream_executions", "retry_evidence")
                             .replace("demo.retail_monitoring.pipeline_runs", "retry_summaries")
                             .replace("demo.retail_monitoring.streaming_metrics", EMPTY_METRICS), args=args)

    result = production_assignments("09_maintenance.py", {"active_attempts"},
                                    scope={"spark": Session(), "CAT": "demo", "generation": gen},
                                    function="streaming_recovery_eligible")
    assert result["active_attempts"] == 6


def test_maintenance_requires_matching_ordered_microbatch_retry(spark):
    # Other streams and future or contradictory successes cannot supersede
    # a failed AvailableNow microbatch on a shared monitoring table.
    generation = "b" * 32
    stream = "retail_orders_available_now"
    base = datetime(2020, 1, 1, tzinfo=timezone.utc)
    t1, t2 = base + timedelta(seconds=1), base + timedelta(seconds=2)
    rows = []
    for batch in range(9):
        failed_id, retry_id = f"{2*batch:032x}", f"{2*batch+1:032x}"
        if batch == 8:
            batch = -1
        rows.append((stream, generation, batch, failed_id, "FAILED", base, t1, 0))
        rows.append(("other" if batch == 1 else stream, generation, batch,
                     failed_id if batch == 2 else retry_id, "SUCCEEDED",
                     t2 + timedelta(seconds=1) if batch == 3 else t1,
                     datetime(2199, 1, 1, tzinfo=timezone.utc) if batch == 4 else t2,
                     {6: None, 7: -1}.get(batch, 0)))
        if batch == 5:
            rows.append(rows[-1])
    spark.createDataFrame(rows, "stream_name string, checkpoint_id string, microbatch_id long, "
                          "invocation_id string, status string, batch_started_at timestamp, batch_finished_at timestamp, bronze_rows long"
                          ).createOrReplaceTempView("retry_metrics")

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.streaming_metrics", "retry_metrics"), args=args)

    result = production_assignments("09_maintenance.py", {"unresolved"},
                                    scope={"spark": Session(), "CAT": "demo", "generation": generation},
                                    function="streaming_recovery_eligible")
    assert result["unresolved"] == 8


def test_stream_finalizer_validates_all_receipts_for_this_invocation(spark):
    generation, invocation = "b" * 32, "a" * 32
    stream = "retail_orders_available_now"

    class Session:
        def sql(self, query, args):
            return spark.sql(query.replace("demo.retail_monitoring.streaming_metrics", "test_final_metrics"), args=args)

    scope = dict(spark=Session(), CAT="demo", STREAM_NAME=stream, CHECKPOINT_ID=generation, RUN_ID=invocation)
    read = production_function("06_realtime_streaming.py", "collect_committed_stream_rows", scope)

    def collect(rows):
        spark.createDataFrame(rows, "stream_name string, checkpoint_id string, microbatch_id long, "
                              "invocation_id string, status string, bronze_rows long"
                              ).createOrReplaceTempView("test_final_metrics")
        return read()

    valid = (stream, generation, 1, invocation, "SUCCEEDED", 3)
    unrelated = (stream, generation, 1, "c" * 32, "FAILED", 17)
    assert collect([unrelated]) == 0
    assert collect([valid, unrelated, (stream, generation, 2, invocation, "SUCCEEDED", 0)]) == 3
    for extra in [valid, (stream, generation, 2, invocation, "SUCCEEDED", None),
                  (stream, generation, 2, invocation, "SUCCEEDED", -1),
                  (stream, generation, 2, invocation, "FAILED", 2),
                  (stream, "d" * 32, 2, invocation, "SUCCEEDED", 2),
                  ("other", generation, 2, invocation, "SUCCEEDED", 2)]:
        with pytest.raises(RuntimeError, match="microbatch"):
            collect([valid, extra])
