"""Bound configured task attempts along a DAG; never infer runtime acceptance."""

import argparse
import json
from pathlib import Path

HEADROOM_SECONDS = 600


def nonnegative(value, field, *, positive=False):
    if type(value) is not int or value < (1 if positive else 0):
        raise ValueError(f"{field} must be a finite {'positive' if positive else 'nonnegative'} integer")
    return value


def execution_budget(job):
    """Return the longest configured retry path plus fixed orchestration headroom.

    Retry intervals run from attempt start, so a task costs timeout + retries *
    max(timeout, interval). A failure just before timeout can still be retried
    even with retry_on_timeout=false. Unknown graph shapes fail closed.
    """
    deadline = nonnegative(job.get("timeout_seconds"), "job timeout", positive=True)
    tasks = job.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("Expected a nonempty task graph")
    indexed, costs, dependencies = {}, {}, {}
    for task in tasks:
        if not isinstance(task, dict):
            raise ValueError("Invalid task")
        key = task.get("task_key")
        if not isinstance(key, str) or not key.strip() or key in indexed:
            raise ValueError("Invalid or duplicate task key")
        if any(field in task for field in ("for_each_task", "run_job_task", "condition_task")):
            raise ValueError("Nested or conditional task budgets require a separate reviewed bound")
        timeout = nonnegative(task.get("timeout_seconds"), f"{key} timeout", positive=True)
        retries = nonnegative(task.get("max_retries"), f"{key} max_retries")
        interval_ms = nonnegative(task.get("min_retry_interval_millis", 0), f"{key} retry interval")
        if type(task.get("retry_on_timeout")) is not bool:
            raise ValueError("Every task needs an explicit timeout retry policy")
        if "notebook_task" in task and task.get("disable_auto_optimization") is not True:
            raise ValueError("Serverless automatic retries must be disabled to bound notebook attempts")
        dependencies[key] = []
        for dependency in task.get("depends_on", []):
            if not isinstance(dependency, dict) or set(dependency) != {"task_key"}:
                raise ValueError("Invalid task dependency")
            dependencies[key].append(dependency["task_key"])
        if len(set(dependencies[key])) != len(dependencies[key]):
            raise ValueError("Duplicate task dependency")
        indexed[key] = task
        costs[key] = timeout + retries * max(timeout, (interval_ms + 999) // 1000)
    if any(dep not in indexed for parents in dependencies.values() for dep in parents):
        raise ValueError("Unknown task dependency")
    visiting, totals = set(), {}

    def duration(key):
        if key in visiting:
            raise ValueError("Task dependency cycle")
        if key not in totals:
            visiting.add(key)
            totals[key] = costs[key] + max((duration(dep) for dep in dependencies[key]), default=0)
            visiting.remove(key)
        return totals[key]

    critical = max(duration(key) for key in indexed)
    required = critical + HEADROOM_SECONDS
    if deadline < required:
        raise ValueError(f"Job timeout {deadline}s is below retry path {critical}s + {HEADROOM_SECONDS}s headroom")
    return {"configured_timeout_seconds": deadline, "critical_path_seconds": critical,
            "headroom_seconds": deadline - critical, "task_attempt_budgets": costs}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("resource_files", nargs="+")
    args = parser.parse_args()
    import yaml
    results = {}
    for path in args.resource_files:
        resource = yaml.safe_load(Path(path).read_text())
        for name, job in resource.get("resources", {}).get("jobs", {}).items():
            if name in results:
                raise ValueError("Duplicate job across resource files")
            results[name] = execution_budget(job)
    if not results:
        raise ValueError("No jobs found")
    print(json.dumps(results, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
