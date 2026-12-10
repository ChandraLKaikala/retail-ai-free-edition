"""Read a fixed, bounded inventory of the three projects without starting work."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re

from databricks_release_check import databricks_get
from databricks_schedule_status import ACTIVE_STATES, HISTORY_LIMIT, recent_runs, start_time, summarize

WORKSPACE = "https://dbc-11dcf304-ed66.cloud.databricks.com"
REPOSITORY = "ChandraLKaikala/retail-ai-free-edition"
JOBS = {
    "retail": "811838708955398",
    "careflow360": "484367296292508",
    "johnsnow": "1006176148395277",
}
PIPELINES = {
    "retail": "1db25312-b953-48a5-8a4f-93911b371c9d",
    "careflow360": "dde7c33b-8715-4666-8f6b-ad2af0848966",
}
APP = "retail-ai-platform"
KNOWN_LIFECYCLES = ACTIVE_STATES | {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
KNOWN_RESULTS = {"SUCCESS", "FAILED", "TIMEDOUT", "CANCELED", "MAXIMUM_CONCURRENT_RUNS_REACHED",
                 "EXCLUDED", "SUCCESS_WITH_FAILURES", "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "DISABLED"}
KNOWN_TRIGGERS = {"PERIODIC", "ONE_TIME", "RETRY", "RUN_JOB_TASK", "FILE_ARRIVAL", "CONTINUOUS", "TABLE", "CONTINUOUS_RESTART", "MODEL", "JOB_COMPLETION"}
DURATION_FIELDS = ("run_duration", "execution_duration", "setup_duration", "cleanup_duration", "queue_duration")


def severity(observations):
    states = {entry["status"] for entry in observations}
    return "alert" if "alert" in states else "unknown" if "unknown" in states else "healthy"


def safe_read(function, *args):
    try:
        return function(*args), None
    except (Exception, SystemExit):
        # CLI stderr, exception messages, workspace metadata and credentials
        # never enter the report. Each remaining resource is still inspected.
        return None, "read_failed"


def run_evidence(run, now):
    if run is None:
        return None
    state = run["state"]
    if (state.get("life_cycle_state") not in KNOWN_LIFECYCLES
            or state.get("result_state") not in KNOWN_RESULTS | {None}
            or run.get("trigger") not in KNOWN_TRIGGERS
            or (state.get("result_state") == "SUCCESS" and state.get("life_cycle_state") != "TERMINATED")):
        raise ValueError("Unrecognized run state")
    record = {"run_id": run["run_id"], "started_at": start_time(run).isoformat(),
              "start_age_seconds": int((now - start_time(run)).total_seconds()),
              "trigger": run["trigger"], "life_cycle_state": state["life_cycle_state"],
              "result_state": state.get("result_state")}
    for key in (*DURATION_FIELDS, "attempt_number"):
        value = run.get(key)
        if value is not None and (type(value) is not int or value < 0):
            raise ValueError("Invalid numeric run metric")
        record[key] = value
    record["duration_unit"] = "milliseconds"
    record["retry_observation"] = "reported" if record["attempt_number"] is not None else "not_reported"
    return record


def job_observation(project, identity, now, get_resource, get_history):
    observed = {"project": project, "job_id": identity, "status": "unknown", "reasons": [],
                "expected_pause_status": "PAUSED" if project == "johnsnow" else "UNPAUSED"}
    live, config_error = safe_read(get_resource, "jobs", identity)
    runs, history_error = safe_read(get_history, identity, now)
    if config_error or history_error:
        observed["reasons"] = (["configuration_read_failed"] if config_error else []) + (
            ["history_read_failed"] if history_error else [])
        return observed
    try:
        if (not isinstance(live, dict) or type(live.get("job_id")) not in (str, int)
                or str(live["job_id"]) != identity or not isinstance(live.get("settings"), dict)):
            raise ValueError("Invalid job identity/configuration")
        settings = live["settings"]
        schedule = settings.get("schedule", {})
        if not isinstance(schedule, dict):
            raise ValueError("Invalid schedule")
        result = summarize(schedule, runs, now)
        observed["schedule_status"] = result["status"]
        if result["status"].endswith("NOT_EVALUATED") or result["status"] == "HISTORY_LIMIT_REACHED":
            observed["reasons"].append("schedule_or_history_not_evaluated")
            return observed
        # Validate every retained row, even if it is not chosen for the summary.
        for run in runs:
            if "job_id" in run and (type(run["job_id"]) not in (str, int) or str(run["job_id"]) != identity):
                raise ValueError("Run history belongs to another job")
            run_evidence(run, now)
        observed["latest_scheduled_run"] = run_evidence(result["latest"], now)
        observed["latest_successful_run"] = run_evidence(result["latest_success"], now)
        observed["last_scheduled_failure"] = run_evidence(result["last_failure"], now)
        latest = max(runs, key=start_time, default=None)
        observed["latest_run"] = run_evidence(latest, now)
        observed["expected_slot_at"] = result["expected"].isoformat() if result.get("expected") else None
        observed["pause_status"] = schedule.get("pause_status")
        observed["history_rows"] = len(runs)
        timeout = settings.get("timeout_seconds")
        if timeout is not None and (type(timeout) is not int or timeout <= 0):
            raise ValueError("Invalid job timeout")
        observed["configured_timeout_seconds"] = timeout
        observed["status"] = "healthy"
        if observed["pause_status"] != observed["expected_pause_status"]:
            observed["status"] = "alert"
            observed["reasons"].append("unexpected_schedule_pause_status")
        if settings.get("max_concurrent_runs") != 1 or type(settings.get("max_concurrent_runs")) is not int:
            observed["status"] = "alert"
            observed["reasons"].append("single_writer_contract_changed")
        if result["status"] in {"UNSUCCESSFUL", "NO_SCHEDULED_RUN_OBSERVED"}:
            observed["status"] = "alert"
            observed["reasons"].append("failed_or_missing_scheduled_run")
        if project == "johnsnow":
            parameters = settings.get("parameters", [])
            if not isinstance(parameters, list) or any(not isinstance(item, dict) for item in parameters):
                raise ValueError("Invalid provider parameters")
            flags = [item.get("default") for item in parameters if item.get("name") == "marketplace_use_authorized"]
            observed["provider_default_disabled"] = flags == ["false"]
            if not observed["provider_default_disabled"]:
                observed["status"] = "alert"
                observed["reasons"].append("provider_default_not_disabled")
            if any(run["state"]["life_cycle_state"] in ACTIVE_STATES for run in runs):
                observed["status"] = "alert"
                observed["reasons"].append("provider_run_active_during_hold")
            if not observed["reasons"]:
                observed["reasons"].append("expected_provider_hold")
        elif result["status"] == "LATER_SCHEDULED_SUCCESS":
            observed["reasons"].append("scheduled_success_after_failure")
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        observed.update(status="unknown", reasons=["invalid_job_observation"])
    return observed


def pipeline_observation(project, identity, now, get_resource):
    observed = {"project": project, "pipeline_id": identity, "status": "unknown", "reasons": []}
    live, error = safe_read(get_resource, "pipelines", identity)
    if error:
        observed["reasons"].append("pipeline_read_failed")
        return observed
    if (not isinstance(live, dict) or live.get("pipeline_id") != identity
            or not isinstance(live.get("spec"), dict)):
        observed["reasons"].append("invalid_pipeline_observation")
        return observed
    state = live.get("state")
    if type(state) is not str or state not in {
            "IDLE", "RUNNING", "FAILED", "DELETED", "RECOVERING", "RESETTING", "STOPPING", "DEPLOYING", "STARTING"}:
        observed["reasons"].append("pipeline_state_not_evaluated")
        return observed
    observed["state"] = state
    observed["status"] = "alert" if state in {"FAILED", "DELETED"} else "healthy"
    health = live.get("health")
    if health is not None and (type(health) is not str or health not in {"HEALTHY", "UNHEALTHY"}):
        observed.update(status="unknown", reasons=["pipeline_health_not_evaluated"])
        return observed
    observed["reported_health"] = health
    if health == "UNHEALTHY":
        observed.update(status="alert", reasons=["pipeline_reports_unhealthy"])
    if live["spec"].get("serverless") is not True or live["spec"].get("continuous") is not False:
        observed["status"] = "alert"
        observed["reasons"].append("pipeline_execution_contract_changed")
    updates = live.get("latest_updates")
    observed["latest_update_state"] = None
    if updates is not None:
        try:
            if not isinstance(updates, list) or len(updates) > HISTORY_LIMIT:
                raise ValueError("Invalid pipeline update page")
            parsed, seen = [], set()
            for update in updates:
                if not isinstance(update, dict):
                    raise ValueError("Invalid pipeline update")
                identity = update.get("update_id")
                created = update.get("creation_time")
                if (type(identity) is not str or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", identity)
                        or identity in seen or type(created) is not str or len(created) > 40):
                    raise ValueError("Invalid pipeline update identity/time")
                stamp = datetime.fromisoformat(created.replace("Z", "+00:00"))
                if stamp.tzinfo is None or stamp.utcoffset() is None or stamp > now:
                    raise ValueError("Invalid pipeline update time")
                state = update.get("state")
                if type(state) is not str or state not in {
                        "COMPLETED", "FAILED", "CANCELED", "RUNNING", "CREATED", "INITIALIZING", "QUEUED",
                        "RESETTING", "SETTING_UP_TABLES", "WAITING_FOR_RESOURCES", "STOPPING"}:
                    raise ValueError("Unrecognized pipeline update state")
                seen.add(identity)
                parsed.append((stamp, identity, state))
            if parsed:
                stamp, update_id, state = max(parsed)
                observed.update(latest_update_state=state, latest_update_id=update_id,
                                latest_update_created_at=stamp.astimezone(timezone.utc).isoformat())
                if state in {"FAILED", "CANCELED"}:
                    observed["status"] = "alert"
                    observed["reasons"].append("latest_pipeline_update_unsuccessful")
        except (TypeError, ValueError, OverflowError):
            observed.update(status="unknown", reasons=["invalid_pipeline_update_history"])

    return observed


def app_observation(get_resource):
    observed = {"name": APP, "optional": True, "status": "unknown", "reasons": []}
    live, error = safe_read(get_resource, "apps", APP)
    if error:
        observed["reasons"].append("optional_app_read_failed")
        return observed
    if not isinstance(live, dict) or live.get("name") != APP:
        observed["reasons"].append("invalid_optional_app_observation")
        return observed
    compute = live.get("compute_status") or {}
    app = live.get("app_status") or {}
    if not isinstance(compute, dict) or not isinstance(app, dict):
        observed["reasons"].append("invalid_optional_app_observation")
        return observed
    compute_state, app_state = compute.get("state"), app.get("state")
    if type(compute_state) is not str or compute_state not in {
            "ACTIVE", "STARTING", "STOPPED", "STOPPING", "ERROR", "DELETING", "UPDATING"}:
        observed["reasons"].append("optional_compute_state_not_evaluated")
        return observed
    if app_state is not None and (type(app_state) is not str or app_state not in {
            "UNAVAILABLE", "DEPLOYING", "RUNNING", "CRASHED"}):
        observed["reasons"].append("optional_app_state_not_evaluated")
        return observed
    observed.update(compute_state=compute_state, app_state=app_state)
    if compute_state in {"STOPPED", "STOPPING"}:
        observed.update(status="healthy", reasons=["optional_app_stopped"])
    elif compute_state == "ERROR" or app_state == "CRASHED":
        observed.update(status="alert", reasons=["optional_app_error"])
    elif compute_state == "ACTIVE" and app_state == "RUNNING":
        observed.update(status="healthy", reasons=["optional_app_running"])
    elif compute_state in {"STARTING", "UPDATING"} or app_state == "DEPLOYING":
        observed.update(status="healthy", reasons=["optional_app_starting"])
    else:
        observed["reasons"].append("optional_app_availability_not_evaluated")
    return observed


def collect(*, now, repository, commit_sha, workflow_run_id, workflow_run_attempt,
            get_resource=databricks_get, get_history=recent_runs):
    if (not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
            or repository != REPOSITORY or type(commit_sha) is not str
            or not re.fullmatch(r"[0-9a-f]{40}", commit_sha)
            or any(type(value) is not str or not re.fullmatch(r"[1-9][0-9]{0,19}", value)
                   for value in (workflow_run_id, workflow_run_attempt))):
        raise ValueError("Invalid monitoring identity")
    now = now.astimezone(timezone.utc)
    jobs = [job_observation(project, identity, now, get_resource, get_history) for project, identity in JOBS.items()]
    pipelines = [pipeline_observation(project, identity, now, get_resource) for project, identity in PIPELINES.items()]
    app = app_observation(get_resource)
    core_status = severity([*jobs, *pipelines])
    return {
        "schema_version": 1, "repository": repository, "commit_sha": commit_sha,
        "workflow_run_id": workflow_run_id, "workflow_run_attempt": workflow_run_attempt,
        "observed_at": now.isoformat(), "stage": "portfolio-monitoring",
        "status": severity([*jobs, *pipelines, app]), "core_status": core_status,
        "history_window_days": 8, "history_limit_per_job": HISTORY_LIMIT,
        "jobs": jobs, "pipelines": pipelines, "optional_app": app,
        "output_freshness": "not_evaluated", "model_acceptance": "not_evaluated",
    }


def markdown(report):
    lines = ["## Shared operational monitoring", "",
             f"- Observed at `{report['observed_at']}`",
             f"- Monitor commit `{report['commit_sha']}`",
             f"- Portfolio status: **{report['status']}**; core status: **{report['core_status']}**", "",
             "| Resource | Status | Observation |", "| --- | --- | --- |"]
    for job in report["jobs"]:
        reasons = ", ".join(job["reasons"]) or job.get("schedule_status", "unknown")
        lines.append(f"| {job['project']} job {job['job_id']} | {job['status']} | {reasons} |")
    for pipeline in report["pipelines"]:
        reasons = ", ".join(pipeline["reasons"]) or pipeline.get("state", "unknown")
        lines.append(f"| {pipeline['project']} pipeline | {pipeline['status']} | {reasons} |")
    app = report["optional_app"]
    lines.append(f"| Optional Retail App | {app['status']} | {', '.join(app['reasons'])} |")
    lines.extend(["", "A healthy monitoring status permits the expected provider hold and an optional stopped App.",
                  "Run timestamps describe job observations. Output data freshness and model release acceptance are not evaluated.", ""])
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summary", type=Path)
    args = parser.parse_args()
    try:
        if os.environ.get("DATABRICKS_HOST", "").rstrip("/") != WORKSPACE:
            raise ValueError("Unexpected monitoring workspace")
        report = collect(now=datetime.now(timezone.utc), repository=os.environ.get("GITHUB_REPOSITORY"),
                         commit_sha=os.environ.get("GITHUB_SHA"), workflow_run_id=os.environ.get("GITHUB_RUN_ID"),
                         workflow_run_attempt=os.environ.get("GITHUB_RUN_ATTEMPT"))
    except ValueError:
        parser.error("Set the expected workspace and exact GitHub workflow identity before monitoring.")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    summary = markdown(report)
    if args.summary:
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        args.summary.write_text(summary, encoding="utf-8")
    print(summary)
    return 0 if report["status"] == "healthy" else 1


if __name__ == "__main__":
    raise SystemExit(main())
