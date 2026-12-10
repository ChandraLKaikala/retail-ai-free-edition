"""Validate the Free Edition bundle plan and verify the deployed resource bindings."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


# The live resources adopted by the GitHub Actions target.
PROTECTED_RESOURCES = {
    "jobs.retail_ai_e2e_job": ("job_id", "811838708955398"),
    "pipelines.retail_ai_realtime_pipeline": ("pipeline_id", "1db25312-b953-48a5-8a4f-93911b371c9d"),
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_authentication():
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
    token = os.environ.get("DATABRICKS_TOKEN")
    if host != "https://dbc-11dcf304-ed66.cloud.databricks.com":
        sys.exit("DATABRICKS_HOST must identify the workspace that owns the protected resources.")
    if not token:
        sys.exit("Set DATABRICKS_TOKEN in the databricks-free GitHub environment.")
    request = Request(
        host + "/api/2.1/jobs/list?limit=1",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    try:
        with build_opener(NoRedirect()).open(request, timeout=15) as response:
            if response.status != 200 or not isinstance(json.load(response), dict):
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
    except HTTPError as error:
        sys.exit(f"Databricks Jobs API authentication probe failed with HTTP {error.code}.")
    except (URLError, OSError, ValueError):
        sys.exit("Databricks Jobs API authentication probe failed to return valid JSON.")
    print("Read-only Databricks Jobs API authentication verified.")


def check_compatibility(config):
    resources = config["resources"]
    if any(resources.get(key) for key in ("warehouses", "sql_warehouses")):
        sys.exit("This Free Edition bundle reuses its existing SQL warehouse.")
    if resources.get("clusters"):
        sys.exit("This Free Edition bundle cannot provision classic clusters.")

    compute_keys = {"existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"}
    for key, job in resources["jobs"].items():
        tasks = job["tasks"]
        loop_tasks = [task["for_each_task"]["task"] for task in tasks if "for_each_task" in task]
        if job.get("job_clusters") or any(
            compute_keys.intersection(task) for task in (*tasks, *loop_tasks)
        ):
            sys.exit(f"Free Edition job must use serverless compute: {key}")
        environments = {item["environment_key"]: item["spec"] for item in job.get("environments", [])}
        for task in (*tasks, *loop_tasks):
            if task.get("environment_key") and task["environment_key"] not in environments:
                sys.exit(f"Undefined serverless task environment: {key}")
        for environment, spec in environments.items():
            if any(not re.fullmatch(r"[A-Za-z0-9_.-]+(?:\[[^\]]+\])?==[A-Za-z0-9_.!+-]+", item)
                   for item in spec.get("dependencies", [])):
                sys.exit(f"Unpinned serverless environment dependency: {key}/{environment}")

    for key, pipeline in resources.get("pipelines", {}).items():
        if (
            pipeline.get("serverless") is not True
            or pipeline.get("continuous") is not False
            or pipeline.get("clusters")
        ):
            sys.exit(f"Free Edition pipeline must be triggered and serverless: {key}")


def check_plan(plan):
    entries = plan.get("plan")
    if plan.get("plan_version") != 2 or plan.get("cli_version") != "1.30.0":
        sys.exit("Unexpected Databricks deployment plan format or CLI version.")
    if not isinstance(entries, dict) or not entries:
        sys.exit("Databricks returned an empty or invalid deployment plan.")

    for resource, (identity_key, identity) in PROTECTED_RESOURCES.items():
        entry = entries.get(f"resources.{resource}", {})
        actual = (entry.get("remote_state") or {}).get(identity_key)
        if str(actual) != identity:
            sys.exit(f"Expected deployed resource binding is missing or changed: {resource}")
        if entry.get("action") not in {"skip", "update"}:
            sys.exit(f"Expected deployed resource requires separate review: {resource}")

    for resource, entry in sorted(entries.items()):
        action = entry.get("action")
        if action == "create" and resource.startswith(("resources.warehouses.", "resources.sql_warehouses.")):
            sys.exit(f"Additional SQL warehouse requires review: {resource}")
        if action not in {"skip", "create", "update"}:
            sys.exit(f"Review required for deployment action on {resource}.")
        if action != "skip":
            print(f"{action} {resource}")


def databricks_get(kind, identity):
    try:
        result = subprocess.run(
            ["databricks", kind, "get", identity, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (subprocess.SubprocessError, OSError):
        sys.exit(f"Read-only Databricks smoke check failed for {kind} {identity}.")
    return json.loads(result.stdout)


def check_job_timeouts(live, expected, resource):
    """Reject drift in the bound job's execution contract, not just its schedule."""
    if live.get("timeout_seconds", 0) != expected.get("timeout_seconds", 0):
        sys.exit(f"Live job timeout differs from the deployment target: {resource}")
    if "max_concurrent_runs" in expected and live.get("max_concurrent_runs") != expected["max_concurrent_runs"]:
        sys.exit(f"Live job concurrency differs from the deployment target: {resource}")
    if "enabled" in expected.get("queue", {}) and live.get("queue", {}).get("enabled") is not expected["queue"]["enabled"]:
        sys.exit(f"Live job queue differs from the deployment target: {resource}")

    def index_tasks(settings):
        tasks = settings["tasks"]
        indexed = {task["task_key"]: task for task in tasks}
        if len(indexed) != len(tasks):
            sys.exit(f"Duplicate task keys in job execution contract: {resource}")
        return indexed

    actual_tasks, expected_tasks = index_tasks(live), index_tasks(expected)
    if actual_tasks.keys() != expected_tasks.keys():
        sys.exit(f"Live task graph or timeout contract differs from the deployment target: {resource}")

    def dependencies(task):
        return sorted((item["task_key"], item.get("outcome") or "") for item in task.get("depends_on", []))

    for key, task in expected_tasks.items():
        actual = actual_tasks[key]
        if dependencies(actual) != dependencies(task) or actual.get("run_if", "ALL_SUCCESS") != task.get("run_if", "ALL_SUCCESS"):
            sys.exit(f"Live task dependencies differ from the deployment target: {resource}/{key}")
        if actual.get("timeout_seconds", 0) != task.get("timeout_seconds", 0):
            sys.exit(f"Live task timeout differs from the deployment target: {resource}/{key}")
        if actual.get("retry_on_timeout", False) != task.get("retry_on_timeout", False):
            sys.exit(f"Live timeout retry policy differs from the deployment target: {resource}/{key}")
        if "max_retries" in task and actual.get("max_retries") != task["max_retries"]:
            sys.exit(f"Live task retry count differs from the deployment target: {resource}/{key}")
    # The provider job's explicit authorization flag is part of its safety contract.
    expected_flags = [p.get("default") for p in expected.get("parameters", [])
                      if p.get("name") == "marketplace_use_authorized"]
    if expected_flags:
        actual_flags = [p.get("default") for p in live.get("parameters", [])
                        if p.get("name") == "marketplace_use_authorized"]
        if expected_flags != ["false"] or actual_flags != ["false"]:
            sys.exit(f"Provider authorization must default to false: {resource}")


def smoke_check(summary, config):
    resources = summary["resources"]
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        if str(resources.get(kind, {}).get(key, {}).get("id")) != identity:
            sys.exit(f"Post-deployment bundle binding changed: {resource}")
        if kind == "jobs":
            live = databricks_get(kind, identity)
            target = config["resources"]["jobs"][key]
            check_job_timeouts(live["settings"], target, resource)
            live_schedule = live["settings"].get("schedule", {})
            target_schedule = target["schedule"]
            fields = ("pause_status", "quartz_cron_expression", "timezone_id")
            if any(live_schedule.get(field) != target_schedule[field] for field in fields):
                sys.exit(f"Live job schedule differs from the deployment target: {resource}")
        if kind == "pipelines":
            live = databricks_get(kind, identity)["spec"]
            if live.get("serverless") is not True or live.get("continuous") is not False:
                sys.exit(f"Live pipeline is not triggered and serverless: {resource}")
        print(f"Verified {resource}")


if __name__ == "__main__":
    phase, *arguments = sys.argv[1:]
    if phase == "auth":
        check_authentication()
        sys.exit(0)
    path, *rest = arguments
    with Path(path).open(encoding="utf-8") as document:
        data = json.load(document)
    if phase == "plan":
        check_compatibility(data)
        with Path(rest[0]).open(encoding="utf-8") as document:
            check_plan(json.load(document))
    elif phase == "smoke":
        with Path(rest[0]).open(encoding="utf-8") as document:
            smoke_check(data, json.load(document))
    elif phase == "app":
        identity = "retail-ai-platform"
        expected_source = data["workspace"]["file_path"] + "/extensions/app"
        live = databricks_get("apps", identity)
        deployment = live.get("active_deployment", {})
        if (
            live.get("compute_status", {}).get("state") != "ACTIVE"
            or live.get("app_status", {}).get("state") != "RUNNING"
            or deployment.get("status", {}).get("state") != "SUCCEEDED"
            or deployment.get("source_code_path") != expected_source
            or deployment.get("deployment_id") != rest[0]
        ):
            sys.exit("The expected Retail app snapshot is not running.")
        print("Verified Retail app snapshot")
    else:
        sys.exit(f"Unknown deployment check: {phase}")
