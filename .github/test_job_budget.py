"""Exercise graph and retry bounds, including insufficient old job deadlines."""

from copy import deepcopy
from pathlib import Path
import unittest
import yaml

from job_budget import execution_budget


def task(key, seconds, dependencies=(), retries=0):
    return {"task_key": key, "timeout_seconds": seconds, "max_retries": retries,
            "retry_on_timeout": False, "disable_auto_optimization": True,
            "notebook_task": {}, "depends_on": [{"task_key": dep} for dep in dependencies]}


class BudgetTests(unittest.TestCase):
    def setUp(self):
        self.job = {"timeout_seconds": 1200, "tasks": [
            task("ingest", 100, retries=1), task("short", 50, ["ingest"]),
            task("long", 200, ["ingest"]), task("gate", 100, ["short", "long"])]}

    def test_branch_join_uses_critical_path(self):
        self.assertEqual(execution_budget(self.job)["critical_path_seconds"], 500)

    def test_retry_interval_is_measured_from_attempt_start(self):
        self.job["tasks"][0]["min_retry_interval_millis"] = 200001
        self.job["timeout_seconds"] = 1500
        self.assertEqual(execution_budget(self.job)["critical_path_seconds"], 601)

    def test_error_near_deadline_costs_retry_even_when_timeouts_do_not_retry(self):
        self.assertEqual(execution_budget(self.job)["task_attempt_budgets"]["ingest"], 200)

    def test_rejects_short_deadline_unlimited_retries_and_auto_optimization(self):
        for key, value in (("max_retries", -1), ("timeout_seconds", True),
                           ("retry_on_timeout", None), ("disable_auto_optimization", False)):
            invalid = deepcopy(self.job)
            invalid["tasks"][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                execution_budget(invalid)
        self.job["timeout_seconds"] = 1000
        with self.assertRaisesRegex(ValueError, "below"):
            execution_budget(self.job)

    def test_rejects_cycles_unknown_and_duplicate_dependencies(self):
        for deps in (["gate"], ["unknown"], ["short", "short"]):
            invalid = deepcopy(self.job)
            invalid["tasks"][0]["depends_on"] = [{"task_key": value} for value in deps]
            with self.subTest(deps=deps), self.assertRaises(ValueError):
                execution_budget(invalid)

    def test_repository_jobs_have_explicit_sufficient_budgets(self):
        root = Path(__file__).resolve().parents[1]
        jobs = []
        for path in (root / "resources").glob("*.yml"):
            data = yaml.safe_load(path.read_text())
            jobs.extend(data.get("resources", {}).get("jobs", {}).values())
        self.assertTrue(jobs)
        for job in jobs:
            execution_budget(job)


if __name__ == "__main__":
    unittest.main()
