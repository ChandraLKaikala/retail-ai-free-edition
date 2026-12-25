"""Inspect a bounded window of scheduled runs without starting any workloads."""

from datetime import datetime, time, timedelta, timezone
import re
import subprocess
import sys
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from databricks_release_check import PROTECTED_RESOURCES, databricks_get, parse_release_evidence


DAILY_CRON = re.compile(r"0 ([0-9]{1,2}) ([0-9]{1,2}) \* \* \?")
ACTIVE_STATES = {"PENDING", "RUNNING", "TERMINATING", "WAITING_FOR_RETRY", "QUEUED", "BLOCKED"}
HISTORY_LIMIT = 25
GRACE = timedelta(hours=2)
TERMINAL_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
# Databricks Jobs API enum values. Unrecognized values are not evidence that
# a run was manual, failed, or missing.
TRIGGERS = {"CONTINUOUS", "CONTINUOUS_RESTART", "FILE_ARRIVAL", "JOB_COMPLETION",
            "ONE_TIME", "PERIODIC", "RETRY", "RUN_JOB_TASK", "TABLE"}
OUTCOMES = {"CANCELED", "DISABLED", "EXCLUDED", "FAILED", "MAXIMUM_CONCURRENT_RUNS_REACHED",
            "SUCCESS", "SUCCESS_WITH_FAILURES", "TIMEDOUT", "UPSTREAM_CANCELED", "UPSTREAM_FAILED"}


def latest_daily_tick(schedule, now):
    if not isinstance(schedule, dict) or now.utcoffset() is None:
        return None
    expression = schedule.get("quartz_cron_expression")
    timezone_id = schedule.get("timezone_id")
    if not isinstance(expression, str) or not isinstance(timezone_id, str):
        return None
    match = DAILY_CRON.fullmatch(expression)
    if not match:
        return None
    try:
        clock = time(int(match[2]), int(match[1]))
        if not re.fullmatch(r"[A-Za-z][A-Za-z_0-9+.-]*(?:/[A-Za-z_0-9+.-]+)*", timezone_id):
            return None
        if (len(timezone_id) > 255 or timezone_id in {"localtime", "posixrules"}
                or timezone_id.startswith(("right/", "posix/"))):
            return None
        zone = ZoneInfo(timezone_id)
    except (OSError, ValueError, ZoneInfoNotFoundError):
        return None

    now = now.astimezone(timezone.utc)
    day = now.astimezone(zone).date()
    tick = datetime.combine(day, clock, zone)
    # During a spring gap the nonexistent time can map to a future UTC
    # instant even though the wall clock has already passed the slot.
    if (tick.astimezone(timezone.utc) > now
            and now.astimezone(zone).time() < clock):
        tick = datetime.combine(day - timedelta(days=1), clock, zone)
    if tick.utcoffset() != tick.replace(fold=1).utcoffset():
        return None
    return tick.astimezone(timezone.utc)


def start_time(run):
    return datetime.fromtimestamp(run["start_time"] / 1000, tz=timezone.utc)


def validated_history(runs, now, history_limit):
    """Reject ambiguous or impossible observations before classifying a slot."""
    if now.utcoffset() is None or not isinstance(runs, list) or type(history_limit) is not int or history_limit < 1 or len(runs) > history_limit:
        return None
    seen = set()
    for run in runs:
        if not isinstance(run, dict):
            return None
        identity = run.get("run_id")
        stamp = run.get("start_time")
        state = run.get("state")
        if (type(identity) is not int or not 0 < identity < 2**63 or identity in seen
                or type(stamp) is not int or stamp <= 0
                or not isinstance(state, dict)
                or not isinstance(run.get("trigger"), str) or run["trigger"] not in TRIGGERS
                or not isinstance(state.get("life_cycle_state"), str)
                or state["life_cycle_state"] not in ACTIVE_STATES | TERMINAL_STATES):
            return None
        lifecycle = state["life_cycle_state"]
        result = state.get("result_state")
        if result is not None and (not isinstance(result, str) or result not in OUTCOMES):
            return None
        if result == "SUCCESS" and lifecycle not in ACTIVE_STATES | {"TERMINATED"}:
            return None
        duration = run.get("run_duration")
        if duration is not None and (type(duration) is not int or not 0 <= duration < 2**63):
            return None
        try:
            if start_time(run) > now:
                return None
            end = run.get("end_time", 0)
            if (type(end) is not int or end < 0
                    or (end == 0 and "end_time" in run and lifecycle == "TERMINATED" and result is not None)
                    or (end and (end < stamp or datetime.fromtimestamp(end / 1000, timezone.utc) > now))):
                return None
            if duration is not None and lifecycle in TERMINAL_STATES:
                observed_ms = (now.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)
                if duration > (end or observed_ms) - stamp:
                    return None
        except (ValueError, OverflowError, OSError, TypeError):
            return None
        seen.add(identity)
    return runs


def terminal_success(run):
    state = run["state"]
    return state["life_cycle_state"] == "TERMINATED" and state.get("result_state") == "SUCCESS"


def summarize(schedule, runs, now, history_limit=HISTORY_LIMIT):
    """Classify an observed daily slot and retain prior scheduled failure evidence."""
    if validated_history(runs, now, history_limit) is None:
        return {"status": "HISTORY_NOT_EVALUATED", "latest": None,
                "latest_success": None, "latest_scheduled_success": None, "last_failure": None}
    now = now.astimezone(timezone.utc)
    scheduled = sorted(
        (run for run in runs if run.get("trigger") == "PERIODIC"),
        key=lambda run: (start_time(run), run["run_id"]),
        reverse=True,
    )
    failed = [
        run for run in scheduled
        if run.get("state", {}).get("life_cycle_state") in TERMINAL_STATES
        and run["state"].get("result_state") != "SUCCESS"
        and (run["state"]["life_cycle_state"] != "TERMINATED" or run["state"].get("result_state") is not None)
    ]
    by_start_and_id = lambda run: (start_time(run), run["run_id"])
    snapshot = {
        "latest": scheduled[0] if scheduled else None,
        "latest_success": max(filter(terminal_success, runs), key=by_start_and_id, default=None),
        "latest_scheduled_success": next(filter(terminal_success, scheduled), None),
        "last_failure": failed[0] if failed else None,
    }
    # Numeric run IDs are identities, not a tie breaker for start times.
    for key, candidates in (("latest", scheduled), ("last_failure", failed),
                            ("latest_success", runs), ("latest_scheduled_success", scheduled)):
        selected = snapshot[key]
        if selected and sum(
            row["start_time"] == selected["start_time"]
            and (not key.endswith("success") or terminal_success(row)) for row in candidates
        ) > 1:
            snapshot[key] = None
    if not isinstance(schedule, dict):
        return {"status": "SCHEDULE_NOT_EVALUATED", **snapshot}
    if schedule.get("pause_status") == "PAUSED":
        return {"status": "PAUSED", **snapshot}
    tick = latest_daily_tick(schedule, now)
    if schedule.get("pause_status") != "UNPAUSED" or tick is None:
        return {"status": "SCHEDULE_NOT_EVALUATED", **snapshot}

    snapshot["expected"] = tick
    expected_window = [run for run in scheduled if tick <= start_time(run) <= tick + GRACE]
    if expected_window:
        if len(expected_window) > 1 and start_time(expected_window[0]) == start_time(expected_window[1]):
            return {"status": "SCHEDULED_ORDER_AMBIGUOUS", **snapshot}
        result = expected_window[0]["state"]
        if result.get("life_cycle_state") in ACTIVE_STATES:
            status = "IN_PROGRESS"
        elif result["life_cycle_state"] == "TERMINATED" and result.get("result_state") == "SUCCESS":
            status = (
                "LATER_SCHEDULED_SUCCESS"
                if any(run in failed for run in expected_window)
                else "SUCCEEDED"
            )
        elif result.get("life_cycle_state") in TERMINAL_STATES:
            status = ("RUN_STATE_NOT_EVALUATED" if result["life_cycle_state"] == "TERMINATED"
                      and result.get("result_state") is None else "UNSUCCESSFUL")
        else:
            status = "RUN_STATE_NOT_EVALUATED"
        return {"status": status, **snapshot}

    if scheduled and start_time(scheduled[0]) > tick + GRACE:
        return {"status": "LATE_SCHEDULED_RUN_UNATTRIBUTED", **snapshot}

    if len(runs) >= history_limit and min(map(start_time, runs)) >= tick:
        return {"status": "HISTORY_LIMIT_REACHED", **snapshot}
    status = "AWAITING_SCHEDULED_RUN" if now - tick <= GRACE else "NO_SCHEDULED_RUN_OBSERVED"
    return {"status": status, **snapshot}


def recent_runs(job_id, now):
    # Both ends use the same UTC observation instant as the classifier.
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("Schedule history requires an aware observation time")
    end = (now.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)
    start = end - 8 * 86400000
    try:
        call = subprocess.run(
            ["databricks", "jobs", "list-runs", "--job-id", job_id, "--limit",
             str(HISTORY_LIMIT), "--start-time-from", str(start), "--start-time-to",
             str(end), "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if len(call.stdout.encode("utf-8")) > 4 * 1024 * 1024:
            raise ValueError("Oversized schedule history")
        data = parse_release_evidence(call.stdout, expected_type=list)
        if any(
            not isinstance(run, dict) or type(run.get("job_id")) is not int
            or str(run["job_id"]) != job_id
            for run in data
        ):
            sys.exit("Databricks Jobs history did not confirm the requested job.")
        if len(data) > HISTORY_LIMIT or any(
            type(run.get("start_time")) is not int or not start <= run["start_time"] <= end for run in data
        ):
            sys.exit("Databricks Jobs history exceeded its bounded observation window.")
        return data
    except (OSError, ValueError, subprocess.SubprocessError):
        sys.exit(f"Could not read the bounded run history for job {job_id}.")


def main():
    now = datetime.now(timezone.utc)
    for resource, (_, job_id) in PROTECTED_RESOURCES.items():
        if not resource.startswith("jobs."):
            continue
        settings = databricks_get("jobs", job_id)["settings"]
        status = summarize(settings.get("schedule", {}), recent_runs(job_id, now), now)
        print(f"\n{resource} ({job_id}) **{status['status']}**")
        if status.get("expected"):
            print(f"- Expected daily slot at {status['expected'].isoformat()}")
        for label, key in (("Latest observed scheduled run", "latest"), ("Latest observed scheduled failure", "last_failure")):
            run = status[key]
            if run:
                print(f"- {label} {run['run_id']} at {start_time(run).isoformat()}")
        for label, key in (("Latest observed successful scheduled run", "latest_scheduled_success"),
                           ("Latest observed successful run across all triggers", "latest_success")):
            success = status[key]
            if success:
                duration = success.get("run_duration")
                elapsed = f" ({duration / 1000:.1f} seconds)" if type(duration) is int and duration >= 0 else ""
                print(f"- {label} {success['run_id']} at "
                      f"{start_time(success).isoformat()} ({success['trigger']}){elapsed}")


if __name__ == "__main__":
    main()
