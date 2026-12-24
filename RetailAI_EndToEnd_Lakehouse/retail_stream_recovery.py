"""AvailableNow receipt validation and operator-only interrupted start recovery."""

from datetime import datetime, timezone
import re


# Scope the input to one invocation, including conflicting receipts. Filtering
# failures or other checkpoints out before the aggregate can turn them into
# an apparent zero-row success. Only a truly empty invocation may omit batches.
COMMITTED_ROWS_SQL = """
CASE WHEN count(*) = count(DISTINCT microbatch_id)
     AND count_if(stream_name = 'retail_orders_available_now'
                  AND checkpoint_id = :generation AND status = 'SUCCEEDED'
                  AND microbatch_id >= 0 AND bronze_rows >= 0) = count(*)
  THEN COALESCE(SUM(bronze_rows),0) END
"""


def _eligible(schema):
    # The replay must be the unique latest attempt. Count identities before
    # filtering by checkpoint so reuse across generations is also rejected.
    return f"""
    WITH attempts AS (
        SELECT *, count(*) OVER (PARTITION BY invocation_id) AS copies,
               count_if(status = 'RUNNING') OVER (PARTITION BY checkpoint_id) AS running,
               max(started_at) OVER (PARTITION BY checkpoint_id) AS latest,
               count_if(started_at IS NULL) OVER (PARTITION BY workflow_run_id) AS workflow_undated,
               max(started_at) OVER (PARTITION BY workflow_run_id) AS workflow_latest,
               count(*) OVER (PARTITION BY workflow_run_id, started_at) AS workflow_same_start,
               count(*) OVER (PARTITION BY checkpoint_id, started_at) AS same_start
        FROM {schema}.stream_executions
    ), summaries AS (
        SELECT run_id, max(rows_written) AS committed, max(start_time) AS started, max(end_time) AS ended
        FROM {schema}.pipeline_runs
        WHERE notebook = '06_realtime_streaming'
        GROUP BY run_id HAVING count(*) = 1 AND max(status) = 'SUCCEEDED'
    ), batches AS (
        SELECT invocation_id, {COMMITTED_ROWS_SQL} AS committed
        FROM {schema}.streaming_metrics GROUP BY invocation_id
    ), undated AS (
        -- Some older scheduled receipts predate started_at. Only independently
        -- corroborated successes ending before the interruption can be ignored.
        SELECT count(*) AS total, max(h.finished_at) AS latest_finish,
               count_if(h.workflow_run_id RLIKE '^[1-9][0-9]{{0,18}}$' AND try_cast(h.workflow_run_id AS BIGINT) IS NOT NULL
                   AND h.invocation_id RLIKE '^[a-f0-9]{{32}}$' AND h.copies = 1
                   AND h.status = 'SUCCEEDED' AND h.rows_written >= 0
                   AND h.rows_written = s.committed AND s.started <= s.ended AND s.ended <= h.finished_at
                   AND h.rows_written = CASE WHEN m.invocation_id IS NULL THEN 0 ELSE m.committed END) AS verified
        FROM attempts h
        LEFT JOIN summaries s ON s.run_id = h.invocation_id
        LEFT JOIN batches m ON m.invocation_id = h.invocation_id
        WHERE h.checkpoint_id = :generation AND h.started_at IS NULL
    )
    SELECT a.invocation_id, a.checkpoint_id, unix_micros(a.started_at) AS start_us,
           b.invocation_id AS replay_id, b.workflow_run_id,
           unix_micros(b.started_at) AS replay_start_us, unix_micros(b.finished_at) AS end_us,
           b.rows_written AS replay_rows
    FROM attempts a JOIN attempts b ON a.checkpoint_id = b.checkpoint_id
    JOIN summaries s ON b.invocation_id = s.run_id AND b.rows_written = s.committed
    LEFT JOIN batches m ON m.invocation_id = b.invocation_id
    CROSS JOIN undated u
    WHERE a.invocation_id = :interrupted AND a.workflow_run_id = '' AND a.copies = 1
      AND a.checkpoint_id = :generation AND a.status = 'RUNNING' AND a.running = 1
      AND a.finished_at IS NULL AND a.rows_written IS NULL AND a.started_at < :stopped
      AND b.invocation_id = :replay AND b.workflow_run_id RLIKE '^[1-9][0-9]{{0,18}}$' AND try_cast(b.workflow_run_id AS BIGINT) IS NOT NULL
      AND b.copies = 1 AND b.same_start = 1
      AND u.total = u.verified AND (u.total = 0 OR u.latest_finish < a.started_at)
      AND b.started_at = b.latest AND b.started_at > :stopped
      AND b.workflow_undated = 0 AND b.workflow_same_start = 1 AND b.started_at = b.workflow_latest
      AND b.status = 'SUCCEEDED' AND b.finished_at BETWEEN b.started_at AND current_timestamp()
      AND s.started <= b.started_at AND s.ended BETWEEN b.started_at AND b.finished_at
      AND b.rows_written >= 0
      AND NOT EXISTS (SELECT 1 FROM {schema}.pipeline_runs
                      WHERE run_id = :interrupted AND notebook = '06_realtime_streaming')
      AND NOT EXISTS (SELECT 1 FROM {schema}.streaming_metrics WHERE invocation_id = :interrupted)
      AND b.rows_written = CASE WHEN m.invocation_id IS NULL THEN 0 ELSE m.committed END
    """


def reconcile_interrupted_start(spark, fs, *, catalog, generation, interrupted, replay,
                                stopped_at, termination_reference, reviewed=None,
                                exclusive_window=False, apply=False):
    """Preview by default. The operator independently verifies termination and exclusive access."""
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    if interrupted == replay or not all(isinstance(v, str) and re.fullmatch(r"[a-f0-9]{32}", v)
                                        for v in (generation, interrupted, replay)):
        raise ValueError("Invalid checkpoint or invocation identity")
    if not isinstance(termination_reference, str) or not re.fullmatch(r"[A-Za-z0-9_-]{6,80}", termination_reference):
        raise ValueError("Supply the external termination record identifier")
    if not isinstance(stopped_at, datetime) or stopped_at.utcoffset() is None:
        raise ValueError("An independently verified termination instant with timezone is required")
    if type(apply) is not bool or (apply and (exclusive_window is not True or type(reviewed) is not dict)):
        raise ValueError("Apply requires a reviewed preview and an exclusive writer window")
    stopped = stopped_at.astimezone(timezone.utc)
    if stopped > datetime.now(timezone.utc):
        raise ValueError("The verified termination instant cannot be in the future")
    schema = f"{catalog}.retail_monitoring"
    marker = f"/Volumes/{catalog}/retail_monitoring/retail_ai_files/checkpoints/orders_available_now_v4/_retail_generation"
    if fs.head(marker, 64) != generation:
        raise RuntimeError("Checkpoint generation changed")
    args = dict(interrupted=interrupted, replay=replay, generation=generation, stopped=stopped)
    eligible = _eligible(schema)
    matches = spark.sql(eligible, args=args).limit(2).collect()
    if len(matches) != 1:
        raise RuntimeError("No unique, replayed interactive start without completion evidence")
    plan = dict(matches[0].asDict(), catalog=catalog, stopped_at=stopped.isoformat(),
                termination_reference=termination_reference)
    if not apply:
        return plan
    if reviewed != plan or fs.head(marker, 64) != generation:
        raise RuntimeError("Recovery evidence changed after review")
    # Re-evaluate the guards in the write. Do not insert, change a terminal
    # result, infer output counts, or assign credit for the scheduled replay.
    spark.sql(f"""
        MERGE INTO {schema}.stream_executions t USING ({eligible}) s
        ON t.invocation_id = s.invocation_id AND t.checkpoint_id = s.checkpoint_id
        WHEN MATCHED AND t.status = 'RUNNING' AND t.workflow_run_id = ''
          AND t.finished_at IS NULL AND t.rows_written IS NULL
          AND unix_micros(t.started_at) = :start_us AND s.start_us = :start_us
          AND s.workflow_run_id = :workflow AND s.replay_start_us = :replay_start_us
          AND s.end_us = :end_us AND s.replay_rows = :replay_rows
        THEN UPDATE SET status = 'ABANDONED', finished_at = :stopped
    """, args=dict(args, start_us=plan["start_us"], workflow=plan["workflow_run_id"],
                   replay_start_us=plan["replay_start_us"], end_us=plan["end_us"],
                   replay_rows=plan["replay_rows"])).collect()
    result = spark.sql(f"""
        SELECT count(*) AS copies, count_if(checkpoint_id = :generation AND workflow_run_id = ''
            AND unix_micros(started_at) = :start_us AND status = 'ABANDONED'
            AND finished_at = :stopped AND rows_written IS NULL) AS confirmed
        FROM {schema}.stream_executions WHERE invocation_id = :interrupted
    """, args=dict(interrupted=interrupted, generation=generation, start_us=plan["start_us"],
                   stopped=stopped)).first()
    if result.copies != 1 or result.confirmed != 1 or fs.head(marker, 64) != generation:
        raise RuntimeError("Unconfirmed recovery. Inspect the receipts before any further action.")
    return dict(plan, status="ABANDONED")
