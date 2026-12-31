"""Validate the Free Edition bundle plan and verify the deployed resource bindings."""

import json
import math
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
CLASSIC_COMPUTE_KEYS = {"existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"}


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
            limit = 1024 * 1024
            raw = response.read(limit + 1)
            if response.status != 200 or len(raw) > limit:
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
            evidence = parse_release_evidence(raw.decode("utf-8"))
            jobs = evidence.get("jobs")
            if (not isinstance(jobs, list) or len(jobs) > 1
                    or any(not isinstance(job, dict) or type(job.get("job_id")) is not int
                           or not 0 < job["job_id"] < 2**63 for job in jobs)
                    or ("has_more" in evidence and type(evidence["has_more"]) is not bool)
                    or not jobs and evidence.get("has_more")
                    or not isinstance(evidence.get("next_page_token", ""), str)
                    or "error_code" in evidence or evidence.get("error") is not None):
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
    except HTTPError as error:
        sys.exit(f"Databricks Jobs API authentication probe failed with HTTP {error.code}.")
    except (URLError, OSError, ValueError):
        sys.exit("Databricks Jobs API authentication probe failed to return valid JSON.")
    print("Read-only Databricks Jobs API authentication verified.")


def check_single_writer(settings, resource):
    runs = settings.get("max_concurrent_runs")
    if type(runs) is not int or runs != 1:
        sys.exit(f"Protected project job must retain exactly one concurrent run: {resource}")


def check_pipeline_execution(settings, resource):
    if not isinstance(settings, dict):
        sys.exit(f"Missing protected pipeline settings: {resource}")
    if (settings.get("serverless") is not True or settings.get("continuous") is not False
            or settings.get("clusters")):
        sys.exit(f"Free Edition pipeline must be triggered and serverless: {resource}")
    if settings.get("channel", "CURRENT") != "CURRENT":
        sys.exit(f"Protected pipeline must use the CURRENT runtime channel: {resource}")


def check_compatibility(config):
    resources = config["resources"]
    if any(resources.get(key) for key in ("warehouses", "sql_warehouses")):
        sys.exit("This Free Edition bundle reuses its existing SQL warehouse.")
    if resources.get("clusters"):
        sys.exit("This Free Edition bundle cannot provision classic clusters.")

    for key, job in resources["jobs"].items():
        if f"jobs.{key}" in PROTECTED_RESOURCES:
            check_single_writer(job, f"jobs.{key}")
            check_job_timeouts(job, job, f"jobs.{key}")
        tasks = job.get("tasks")
        if not isinstance(tasks, list) or not tasks:
            sys.exit(f"Missing Free Edition task declarations: {key}")
        if job.get("job_clusters") or CLASSIC_COMPUTE_KEYS.intersection(job):
            sys.exit(f"Free Edition job must use serverless compute: {key}")
        all_tasks = []
        for task in tasks:
            if not isinstance(task, dict):
                sys.exit(f"Invalid Free Edition task declaration: {key}")
            all_tasks.append(task)
            if "for_each_task" in task:
                loop = task["for_each_task"]
                inner = loop.get("task") if isinstance(loop, dict) else None
                if not isinstance(inner, dict) or "for_each_task" in inner:
                    sys.exit(f"Unsupported foreach task nesting for Free Edition serverless compute: {key}")
                all_tasks.append(inner)
        if any(CLASSIC_COMPUTE_KEYS.intersection(task) or task.get("libraries") for task in all_tasks):
            sys.exit(f"Free Edition job must use serverless compute and pinned environments: {key}")
        environments = {}
        for item in job.get("environments", []):
            environment = item.get("environment_key")
            if (not isinstance(environment, str) or not environment.strip()
                    or environment in environments or not isinstance(item.get("spec"), dict)):
                sys.exit(f"Invalid or duplicate serverless environment declaration: {key}")
            environments[environment] = item["spec"]
        for task in all_tasks:
            if task.get("environment_key") and task["environment_key"] not in environments:
                sys.exit(f"Undefined serverless task environment: {key}")
        for environment, spec in environments.items():
            dependencies = spec.get("dependencies", [])
            if not isinstance(dependencies, list):
                sys.exit(f"Invalid serverless environment dependency list: {key}/{environment}")
            seen = set()
            for item in dependencies:
                if not isinstance(item, str) or not re.fullmatch(
                    r"[A-Za-z0-9_.-]+(?:\[[^\]]+\])?==[A-Za-z0-9_.!+-]+", item
                ):
                    sys.exit(f"Unpinned serverless environment dependency: {key}/{environment}")
                package = re.sub(r"[-_.]+", "-", item.split("==", 1)[0].split("[", 1)[0]).lower()
                if package in seen:
                    sys.exit(f"Duplicate serverless environment dependency: {key}/{environment}")
                seen.add(package)

    for key, pipeline in resources.get("pipelines", {}).items():
        check_pipeline_execution(pipeline, key)


def check_plan(plan):
    entries = plan.get("plan")
    if type(plan.get("plan_version")) is not int or plan["plan_version"] != 3 or plan.get("cli_version") != "1.32.0":
        sys.exit("Unexpected Databricks deployment plan format or CLI version.")
    if not isinstance(entries, dict) or not entries:
        sys.exit("Databricks returned an empty or invalid deployment plan.")

    for resource, entry in entries.items():
        if not isinstance(entry, dict):
            sys.exit(f"Invalid Databricks deployment plan entry: {resource}")
        # Plan v3 replaces update_id with flags on resources and field changes.
        # Only an absent flag or JSON false is safe (0 compares equal to False).
        if entry.get("changes_id", False) is not False:
            sys.exit(f"Review required for deployment changes_id on {resource}.")
        changes = entry.get("changes", {})
        if not isinstance(changes, dict):
            sys.exit(f"Invalid deployment changes on {resource}.")
        for change in changes.values():
            if not isinstance(change, dict) or change.get("action") not in (
                "skip", "update", "create", "recreate", "delete"
            ):
                sys.exit(f"Invalid deployment change descriptor on {resource}.")
            if change.get("changes_id", False) is not False:
                sys.exit(f"Review required for field changes_id on {resource}.")
        for state_name in ("remote_state", "new_state"):
            state = entry.get(state_name)
            if state is not None and not isinstance(state, dict):
                sys.exit(f"Invalid Databricks deployment plan state: {resource}")

    for resource, (identity_key, identity) in PROTECTED_RESOURCES.items():
        # Another logical resource of the same kind must not compete for
        # the adopted identity, even if its own action looks harmless.
        kind = resource.split(".", 1)[0]
        for other, candidate in entries.items():
            if other == f"resources.{resource}" or not other.startswith(f"resources.{kind}."):
                continue
            for state in (candidate.get("remote_state"), (candidate.get("new_state") or {}).get("value")):
                if isinstance(state, dict) and str(state.get(identity_key)) == identity:
                    sys.exit(f"Conflicting protected resource binding for {resource} and {other}")
        entry = entries.get(f"resources.{resource}", {})
        actual = (entry.get("remote_state") or {}).get(identity_key)
        if type(actual) not in (str, int) or str(actual) != identity:
            sys.exit(f"Expected deployed resource binding is missing or changed: {resource}")
        action = entry.get("action")
        if action not in ("skip", "update"):
            sys.exit(f"Expected deployed resource requires separate review: {resource}")
        if action == "update":
            proposed = (entry.get("new_state") or {}).get("value")
            if isinstance(proposed, dict) and identity_key in proposed:
                proposed_identity = proposed[identity_key]
                if type(proposed_identity) not in (str, int) or str(proposed_identity) != identity:
                    sys.exit(f"Proposed deployment changes the protected resource binding: {resource}")
        if resource.startswith("pipelines."):
            settings = entry["remote_state"]
            if entry["action"] == "update":
                proposed = entry.get("new_state")
                settings = proposed.get("value") if isinstance(proposed, dict) else None
            check_pipeline_execution(settings, resource)

    for resource, entry in sorted(entries.items()):
        action = entry.get("action")
        if action != "skip" and resource.startswith(("resources.warehouses.", "resources.sql_warehouses.")):
            sys.exit(f"Additional SQL warehouse or warehouse mutation requires review: {resource}")
        if action != "skip" and resource.startswith("resources.clusters."):
            sys.exit(f"Classic compute mutation is not allowed in Free Edition: {resource}")
        if action not in ("skip", "create", "update"):
            sys.exit(f"Review required for deployment action on {resource}.")
        if action != "skip":
            print(f"{action} {resource}")


def databricks_get(kind, identity):
    identity_fields = {"jobs": "job_id", "pipelines": "pipeline_id", "apps": "name"}
    if kind not in identity_fields:
        sys.exit("Unknown protected resource type.")
    try:
        result = subprocess.run(
            ["databricks", kind, "get", identity, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        data = parse_release_evidence(result.stdout)
    except (subprocess.SubprocessError, OSError, ValueError):
        sys.exit(f"Read-only Databricks smoke check failed for {kind} {identity}.")
    id_value = data.get(identity_fields[kind])
    if type(id_value) not in (str, int) or str(id_value) != str(identity):
        sys.exit(f"Read-only Databricks response did not confirm the requested {kind} identity.")
    if ("error_code" in data or data.get("error") is not None
            or data.get("has_more", False) is not False
            or any(data.get(token) not in (None, "") for token in ("next_page_token", "prev_page_token"))):
        sys.exit(f"Databricks returned a failed or incomplete {kind} readback.")
    required = {"jobs": "settings", "pipelines": "spec"}.get(kind)
    if required and not isinstance(data.get(required), dict):
        sys.exit(f"Read-only Databricks response lacks valid {kind} configuration.")
    return data


def check_configured_budget(indexed, deadline, resource):
    """Bound configured attempts along dependencies, excluding managed retries."""
    parents, paths, visiting = {}, {}, set()
    for key, task in indexed.items():
        deps = task.get("depends_on", [])
        if (not isinstance(deps, list) or any(
                not isinstance(dep, dict) or set(dep) != {"task_key"}
                or not isinstance(dep["task_key"], str) or dep["task_key"] not in indexed
                for dep in deps)):
            sys.exit(f"Invalid task dependencies: {resource}/{key}")
        parents[key] = [dep["task_key"] for dep in deps]
        if len(set(parents[key])) != len(parents[key]):
            sys.exit(f"Duplicate task dependencies: {resource}/{key}")
        if any(field in task for field in ("for_each_task", "condition_task", "run_job_task")):
            sys.exit(f"Unsupported task shape for timeout validation: {resource}/{key}")

    def duration(key):
        if key in visiting:
            sys.exit(f"Cycle in task dependencies: {resource}/{key}")
        if key not in paths:
            visiting.add(key)
            task = indexed[key]
            timeout = task["timeout_seconds"]
            # Retry intervals are start-to-start. A task can fail just before timeout.
            interval = (task.get("min_retry_interval_millis", 0) + 999) // 1000
            cost = timeout + task.get("max_retries", 0) * max(timeout, interval)
            paths[key] = cost + max((duration(parent) for parent in parents[key]), default=0)
            visiting.remove(key)
        return paths[key]

    envelope = max(duration(key) for key in indexed)
    if resource == "jobs.retail_ai_e2e_job":
        if deadline > 3600 or envelope > 10740:
            sys.exit(f"Job timeout or retry path exceeds reviewed Retail limits: {resource}")
        print(f"Verified {resource} deadline {deadline}s and configured retry path {envelope}s.")


def check_job_timeouts(live, expected, resource):
    """Reject drift in the bound job's execution contract, not just its schedule."""
    def positive_timeout(settings):
        duration = settings.get("timeout_seconds")
        return type(duration) is int and duration > 0

    if (not positive_timeout(live) or not positive_timeout(expected)
            or live["timeout_seconds"] != expected["timeout_seconds"]):
        sys.exit(f"Live job timeout differs from the deployment target: {resource}")
    if "max_concurrent_runs" in expected:
        target_concurrency = expected["max_concurrent_runs"]
        actual_concurrency = live.get("max_concurrent_runs")
        if type(target_concurrency) is not int or type(actual_concurrency) is not int or actual_concurrency != target_concurrency:
            sys.exit(f"Live job concurrency differs from the deployment target: {resource}")
    for settings in (expected, live):
        if "queue" in settings and (not isinstance(settings["queue"], dict)
                                    or type(settings["queue"].get("enabled")) is not bool):
            sys.exit(f"Invalid job queue evidence: {resource}")
    if "queue" in expected and live.get("queue") != expected["queue"]:
        sys.exit(f"Live job queue differs from the deployment target: {resource}")

    def index_tasks(settings):
        tasks = settings.get("tasks")
        if not isinstance(tasks, list) or not tasks:
            sys.exit(f"Missing task timeout metadata: {resource}")
        indexed = {}
        for task in tasks:
            key = task.get("task_key") if isinstance(task, dict) else None
            if (not isinstance(key, str) or not key.strip() or key in indexed
                    or not positive_timeout(task) or type(task.get("retry_on_timeout", False)) is not bool):
                sys.exit(f"Invalid or duplicate task timeout metadata: {resource}")
            indexed[key] = task
        return indexed

    actual_tasks, expected_tasks = index_tasks(live), index_tasks(expected)
    if actual_tasks.keys() != expected_tasks.keys():
        sys.exit(f"Live task graph or timeout contract differs from the deployment target: {resource}")

    for key, task in expected_tasks.items():
        actual = actual_tasks[key]
        if actual.get("timeout_seconds", 0) != task.get("timeout_seconds", 0):
            sys.exit(f"Live task timeout differs from the deployment target: {resource}/{key}")
        if actual.get("retry_on_timeout", False) != task.get("retry_on_timeout", False):
            sys.exit(f"Live timeout retry policy differs from the deployment target: {resource}/{key}")
        # Jobs API omits max_retries when it is zero.
        retries = actual.get("max_retries", 0)
        target_retries = task.get("max_retries", 0)
        if (type(retries) is not int or type(target_retries) is not int
                or retries < 0 or retries != target_retries):
            sys.exit(f"Live task retry count differs from the deployment target: {resource}/{key}")
        # The Jobs API omits a zero retry interval. Preserve that default while
        # rejecting delayed retries that differ from the reviewed execution plan.
        target_interval = task.get("min_retry_interval_millis", 0)
        actual_interval = actual.get("min_retry_interval_millis", 0)
        if (type(target_interval) is not int or target_interval < 0
                or type(actual_interval) is not int or actual_interval != target_interval):
            sys.exit(f"Live task retry interval differs from the deployment target: {resource}/{key}")
        # Only compare an explicit auto-optimization policy: omitted settings are
        # platform managed and are not an assertion that optimization is disabled.
        if "disable_auto_optimization" in task:
            target_policy = task["disable_auto_optimization"]
            actual_policy = actual.get("disable_auto_optimization", False)
            if type(target_policy) is not bool or type(actual_policy) is not bool or actual_policy != target_policy:
                sys.exit(f"Live task retry optimization policy differs from the deployment target: {resource}/{key}")
    check_configured_budget(expected_tasks, expected["timeout_seconds"], resource)
    check_configured_budget(actual_tasks, live["timeout_seconds"], resource)

    def parents(item):
        return sorted(dep["task_key"] for dep in item.get("depends_on", []))

    for key, task in expected_tasks.items():
        actual = actual_tasks[key]
        if parents(actual) != parents(task) or actual.get("run_if", "ALL_SUCCESS") != task.get("run_if", "ALL_SUCCESS"):
            sys.exit(f"Live task dependencies differ from the deployment target: {resource}/{key}")
    # The provider job's explicit authorization flag is part of its safety contract.
    expected_flags = [p.get("default") for p in expected.get("parameters", [])
                      if p.get("name") == "marketplace_use_authorized"]
    if expected_flags:
        actual_flags = [p.get("default") for p in live.get("parameters", [])
                        if p.get("name") == "marketplace_use_authorized"]
        if expected_flags != ["false"] or actual_flags != ["false"]:
            sys.exit(f"Provider authorization must default to false: {resource}")


def check_job_environments(observed, expected, resource, *, saved_plan=False):
    """Compare the actual environment specification, not just its task reference."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch():
        sys.exit(f"{label} task entry point differs (serverless environment) from the bundle target: {resource}")

    def index(job):
        declarations = job.get("environments", [])
        if not isinstance(declarations, list):
            mismatch()
        indexed = {}
        for declaration in declarations:
            if not isinstance(declaration, dict):
                mismatch()
            key = declaration.get("environment_key")
            spec = declaration.get("spec")
            if (not isinstance(key, str) or not key.strip() or key in indexed
                    or not isinstance(spec, dict)):
                mismatch()
            normalized = dict(spec)
            for field in ("dependencies", "java_dependencies"):
                values = normalized.get(field, [])
                if (not isinstance(values, list)
                        or any(not isinstance(value, str) or not value.strip() for value in values)
                        or len(values) != len(set(values))):
                    mismatch()
                # The supported pinned pip requirements are order-independent.
                # Java classpath order is retained.
                normalized[field] = sorted(values) if field == "dependencies" else list(values)
            client = normalized.pop("client", None)
            if client is not None:
                if (not isinstance(client, str) or not client
                        or normalized.get("environment_version", client) != client):
                    mismatch()
                normalized["environment_version"] = client
            for field in ("environment_version", "base_environment"):
                if field in normalized and (not isinstance(normalized[field], str) or not normalized[field]):
                    mismatch()
            indexed[key] = normalized
        for task in job.get("tasks", []):
            key = task.get("environment_key")
            if key is not None and (not isinstance(key, str) or key not in indexed):
                mismatch()
        return indexed

    if index(observed) != index(expected):
        mismatch()


def check_job_entrypoints(observed, expected, resource, *, saved_plan=False):
    """The same task keys can point to different executable targets."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch(task_key=None):
        location = f"{resource}/{task_key}" if task_key else resource
        sys.exit(f"{label} task entry point differs from the bundle target: {location}")

    def index_tasks(job):
        if not isinstance(job, dict) or not isinstance(job.get("tasks"), list) or not job["tasks"]:
            mismatch()
        tasks = {}
        for task in job["tasks"]:
            key = task.get("task_key") if isinstance(task, dict) else None
            if not isinstance(key, str) or not key or key in tasks:
                mismatch()
            tasks[key] = task
        return tasks

    def resolve_pipeline(pipeline_id, task_key):
        if not isinstance(pipeline_id, str) or not pipeline_id:
            mismatch(task_key)
        if pipeline_id.startswith("${"):
            match = re.fullmatch(r"\$\{resources\.(pipelines\.[A-Za-z0-9_-]+)\.id\}", pipeline_id)
            binding = PROTECTED_RESOURCES.get(match[1]) if match else None
            if not binding or binding[0] != "pipeline_id":
                mismatch(task_key)
            return binding[1]
        return pipeline_id

    def recipients(settings):
        # Jobs returns empty notification blocks even when none are configured.
        # Compare destinations by event, independent of recipient order.
        result = {}
        for channel in ("email_notifications", "webhook_notifications"):
            events = settings.get(channel, {})
            if not isinstance(events, dict):
                mismatch()
            for event, values in events.items():
                if not event.startswith("on_"):
                    continue
                if not isinstance(values, list):
                    mismatch()
                ids = [item.get("id") if channel == "webhook_notifications" and isinstance(item, dict)
                       else item if channel == "email_notifications" else None for item in values]
                if any(type(item) is not str or not item.strip() for item in ids):
                    mismatch()
                if ids:
                    result[channel, event] = sorted(ids)
        return result

    target_tasks, actual_tasks = index_tasks(expected), index_tasks(observed)
    # Compare configured run_as, not the service-derived run_as_user_name.
    if (any(observed.get(field) != expected.get(field) for field in ("run_as", "trigger", "continuous"))
            or recipients(observed) != recipients(expected)):
        mismatch()
    if target_tasks.keys() != actual_tasks.keys():
        mismatch()
    for job in (observed, expected):
        if job.get("job_clusters") or job.get("git_source") or CLASSIC_COMPUTE_KEYS.intersection(job):
            mismatch()
    if observed.get("parameters", []) != expected.get("parameters", []):
        mismatch()
    check_job_environments(observed, expected, resource, saved_plan=saved_plan)
    for key, target in target_tasks.items():
        actual = actual_tasks[key]
        if any(CLASSIC_COMPUTE_KEYS.intersection(task) or task.get("libraries") for task in (actual, target)):
            mismatch(key)
        if (type(target.get("disabled", False)) is not bool
                or actual.get("disabled", False) is not target.get("disabled", False)
                or recipients(actual) != recipients(target)):
            mismatch(key)
        kinds = {name for name in target if name.endswith("_task")}
        actual_kinds = {name for name in actual if name.endswith("_task")}
        if kinds != actual_kinds or len(kinds) != 1 or target.get("environment_key") != actual.get("environment_key"):
            mismatch(key)
        kind, = kinds
        target_entry, actual_entry = target[kind], actual[kind]
        if not isinstance(target_entry, dict) or not isinstance(actual_entry, dict):
            mismatch(key)
        if kind == "notebook_task":
            path = target_entry.get("notebook_path")
            target_parameters = target_entry.get("base_parameters", {})
            actual_parameters = actual_entry.get("base_parameters", {})
            if (not isinstance(path, str) or not path or path != actual_entry.get("notebook_path")
                    or target_entry.get("source", "WORKSPACE") != actual_entry.get("source", "WORKSPACE")
                    or not isinstance(target_parameters, dict) or not isinstance(actual_parameters, dict)
                    or target_parameters != actual_parameters):
                mismatch(key)
        elif kind == "pipeline_task":
            target_id = resolve_pipeline(target_entry.get("pipeline_id"), key)
            actual_id = actual_entry.get("pipeline_id")
            if saved_plan:
                actual_id = resolve_pipeline(actual_id, key)
            actual_options = {"full_refresh": False, **actual_entry}
            target_options = {"full_refresh": False, **target_entry}
            actual_options["pipeline_id"] = actual_id
            target_options["pipeline_id"] = target_id
            if (type(actual_options["full_refresh"]) is not bool or type(target_options["full_refresh"]) is not bool
                    or actual_options != target_options):
                mismatch(key)
        else:
            mismatch(key)


def check_job_schedule(observed, expected, resource):
    actual_schedule = observed.get("schedule")
    target_schedule = expected.get("schedule")
    fields = ("pause_status", "quartz_cron_expression", "timezone_id")
    if (not isinstance(actual_schedule, dict) or not isinstance(target_schedule, dict)
            or any(not isinstance(target_schedule.get(field), str)
                   or not target_schedule[field]
                   or actual_schedule.get(field) != target_schedule[field] for field in fields)):
        sys.exit(f"Protected job schedule differs from the deployment target: {resource}")


def check_saved_job_entrypoints(plan, config):
    for resource in PROTECTED_RESOURCES:
        kind, key = resource.split(".", 1)
        if kind != "jobs":
            continue
        entry = plan["plan"][f"resources.{resource}"]
        observed = (entry.get("new_state") or {}).get("value") if entry["action"] == "update" else entry.get("remote_state")
        check_job_entrypoints(observed, config["resources"]["jobs"][key], resource, saved_plan=True)
        check_job_schedule(observed, config["resources"]["jobs"][key], resource)
        check_job_timeouts(observed, config["resources"]["jobs"][key], resource)


def smoke_check(summary, config):
    resources = summary.get("resources")
    if not isinstance(resources, dict):
        sys.exit("Missing post-deployment resource bindings")
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        entries = resources.get(kind)
        if (not isinstance(entries, dict)
                or any(not isinstance(item, dict) for item in entries.values())
                or [name for name, item in entries.items() if str(item.get("id")) == identity] != [key]):
            sys.exit(f"Missing or ambiguous post-deployment binding: {resource}")
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        if kind == "jobs":
            live = databricks_get(kind, identity)
            check_single_writer(live["settings"], resource)
            target = config["resources"]["jobs"][key]
            check_job_timeouts(live["settings"], target, resource)
            check_job_entrypoints(live["settings"], target, resource)
            check_job_schedule(live["settings"], target, resource)
        if kind == "pipelines":
            live = databricks_get(kind, identity)["spec"]
            check_pipeline_execution(live, resource)
        print(f"Verified {resource}")


def parse_release_evidence(raw, *, expected_type=dict):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result
    def reject_constant(_):
        raise ValueError("Nonfinite JSON value")

    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite JSON value")
        return number

    result = json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_constant, parse_float=finite_float)
    if not isinstance(result, expected_type):
        raise ValueError("Unexpected release evidence JSON type")
    return result


def load_release_json(path, *, max_bytes=16 * 1024 * 1024):
    try:
        with Path(path).open("rb") as document:
            raw = document.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError("Oversized release evidence")
        return parse_release_evidence(raw.decode("utf-8"))
    except (OSError, UnicodeError, ValueError):
        sys.exit("Invalid or oversized Databricks release JSON evidence.")


if __name__ == "__main__":
    phase, *arguments = sys.argv[1:]
    if phase == "auth":
        check_authentication()
        sys.exit(0)
    path, *rest = arguments
    data = load_release_json(path)
    if phase == "plan":
        check_compatibility(data)
        plan = load_release_json(rest[0])
        check_plan(plan)
        check_saved_job_entrypoints(plan, data)
    elif phase == "smoke":
        smoke_check(data, load_release_json(rest[0]))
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
