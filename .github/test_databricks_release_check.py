"""Exercise release policy without workspace access, credentials, or compute."""

import copy
import io
import os
import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError

from databricks_release_check import (
    PROTECTED_RESOURCES,
    NoRedirect,
    check_authentication,
    check_compatibility,
    check_job_timeouts,
    check_plan,
)


class DeploymentPlanTests(unittest.TestCase):
    def setUp(self):
        self.plan = {
            "plan_version": 2,
            "cli_version": "1.30.0",
            "plan": {
                f"resources.{resource}": {
                    "action": "skip",
                    "remote_state": {field: resource_id},
                }
                for resource, (field, resource_id) in PROTECTED_RESOURCES.items()
            },
        }
        self.protected = next(iter(self.plan["plan"]))

    def test_install_allows_new_resource_without_recreating_an_adopted_resource(self):
        self.plan["plan"]["resources.jobs.new_job"] = {"action": "create"}
        check_plan(self.plan)
        self.plan["plan"][self.protected]["action"] = "create"
        with self.assertRaises(SystemExit):
            check_plan(self.plan)

    def test_migration_requires_preserved_binding(self):
        entry = self.plan["plan"][self.protected]
        entry["action"] = "update"
        check_plan(self.plan)
        entry["remote_state"] = {"id": "unexpected_workspace_resource"}
        with self.assertRaisesRegex(SystemExit, "binding is missing or changed"):
            check_plan(self.plan)

    def test_repair_requires_adoption_before_retrying(self):
        adopted = self.plan["plan"].pop(self.protected)
        self.plan["plan"]["resources.jobs.another_job"] = {"action": "skip"}
        with self.assertRaisesRegex(SystemExit, "binding is missing or changed"):
            check_plan(self.plan)
        self.plan["plan"][self.protected] = adopted
        check_plan(self.plan)

    def test_rollback_allows_in_place_update_and_blocks_destructive_actions(self):
        self.plan["plan"][self.protected]["action"] = "update"
        check_plan(self.plan)
        for action in ("delete", "replace", "update_id", "resize", None):
            with self.subTest(action=action):
                invalid = copy.deepcopy(self.plan)
                invalid["plan"]["resources.jobs.another_job"] = {"action": action}
                with self.assertRaisesRegex(SystemExit, "Review required"):
                    check_plan(invalid)

    def test_additional_warehouse_creation_is_rejected(self):
        self.plan["plan"]["resources.warehouses.extra"] = {"action": "create"}
        with self.assertRaisesRegex(SystemExit, "Additional SQL warehouse"):
            check_plan(self.plan)

    def test_invalid_plan_is_rejected(self):
        with self.assertRaisesRegex(SystemExit, "plan format or CLI version"):
            check_plan({**self.plan, "cli_version": "1.31.0"})
        with self.assertRaisesRegex(SystemExit, "empty or invalid"):
            check_plan({**self.plan, "plan": {}})


class FreeEditionTests(unittest.TestCase):
    def setUp(self):
        self.resources = {
            "jobs": {"refresh": {"tasks": [{"task_key": "nested", "for_each_task": {
                "task": {"task_key": "process", "notebook_task": {"notebook_path": "example"}},
            }}]}},
            "pipelines": {"gold": {"serverless": True, "continuous": False}},
        }

    def test_triggered_serverless_resources_pass(self):
        check_compatibility({"resources": self.resources})

    def test_classic_cluster_inside_loop_is_rejected(self):
        self.resources["jobs"]["refresh"]["tasks"][0]["for_each_task"]["task"]["existing_cluster_id"] = "test"
        with self.assertRaisesRegex(SystemExit, "serverless compute"):
            check_compatibility({"resources": self.resources})

    def test_serverless_dependency_requires_exact_version(self):
        job = self.resources["jobs"]["refresh"]
        job["environments"] = [{"environment_key": "ml", "spec": {"dependencies": ["mlflow>=2"]}}]
        with self.assertRaisesRegex(SystemExit, "Unpinned serverless"):
            check_compatibility({"resources": self.resources})
        job["environments"][0]["spec"]["dependencies"] = ["mlflow==2.22.4"]
        check_compatibility({"resources": self.resources})
        job["tasks"][0]["environment_key"] = "unknown"
        with self.assertRaisesRegex(SystemExit, "Undefined serverless"):
            check_compatibility({"resources": self.resources})

    def test_continuous_pipeline_is_rejected(self):
        self.resources["pipelines"]["gold"]["continuous"] = True
        with self.assertRaisesRegex(SystemExit, "triggered and serverless"):
            check_compatibility({"resources": self.resources})


class LiveJobExecutionContractTests(unittest.TestCase):
    def setUp(self):
        self.settings = {
            "timeout_seconds": 3000,
            "max_concurrent_runs": 1,
            "queue": {"enabled": True},
            "tasks": [
                {"task_key": "ingest", "timeout_seconds": 900, "max_retries": 1},
                {"task_key": "validate", "timeout_seconds": 600, "max_retries": 0,
                 "depends_on": [{"task_key": "ingest"}]},
            ],
            "parameters": [{"name": "marketplace_use_authorized", "default": "false"}],
        }

    def test_exact_graph_accepts_reordered_tasks_and_explicit_defaults(self):
        live = copy.deepcopy(self.settings)
        live["tasks"].reverse()
        live["tasks"][0]["run_if"] = "ALL_SUCCESS"
        live["tasks"][0]["retry_on_timeout"] = False
        check_job_timeouts(live, self.settings, "jobs.example")

    def test_rejects_execution_contract_drift(self):
        for name, mutate in (
            ("concurrency", lambda x: x.update(max_concurrent_runs=2)),
            ("queue", lambda x: x.update(queue={"enabled": False})),
            ("extra task", lambda x: x["tasks"].append({"task_key": "unexpected"})),
            ("duplicate task", lambda x: x["tasks"].append(copy.deepcopy(x["tasks"][0]))),
            ("missing task", lambda x: x["tasks"].pop()),
            ("dependencies", lambda x: x["tasks"][1].update(depends_on=[])),
            ("run condition", lambda x: x["tasks"][1].update(run_if="ALL_DONE")),
            ("job timeout", lambda x: x.update(timeout_seconds=1)),
            ("task timeout", lambda x: x["tasks"][0].update(timeout_seconds=1)),
            ("retry timeout", lambda x: x["tasks"][0].update(retry_on_timeout=True)),
            ("retry count", lambda x: x["tasks"][0].update(max_retries=2)),
            ("provider authorization", lambda x: x["parameters"][0].update(default="true")),
            ("missing provider authorization", lambda x: x.update(parameters=[])),
        ):
            with self.subTest(name=name):
                live = copy.deepcopy(self.settings)
                mutate(live)
                with self.assertRaises(SystemExit):
                    check_job_timeouts(live, self.settings, "jobs.example")


class AuthenticationTests(unittest.TestCase):
    def setUp(self):
        self.test_env = {
            "DATABRICKS_HOST": "https://dbc-11dcf304-ed66.cloud.databricks.com/",
            "DATABRICKS_TOKEN": "mock-secret-value",
        }
        self.env = patch.dict(os.environ, self.test_env, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)

    @patch("databricks_release_check.build_opener")
    def test_uses_read_only_jobs_probe_and_blocks_redirects(self, build_opener):
        response = MagicMock()
        response.status = 200
        response.read.return_value = b'{"jobs":[]}'
        opener = build_opener.return_value
        opener.open.return_value.__enter__.return_value = response
        check_authentication()
        request = opener.open.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertTrue(request.full_url.endswith("/api/2.1/jobs/list?limit=1"))
        self.assertEqual(request.get_header("Authorization"), "Bearer mock-secret-value")
        handler = build_opener.call_args.args[0]
        self.assertIsInstance(handler, NoRedirect)
        self.assertIsNone(handler.redirect_request(None, None, 302, None, {}, "https://elsewhere.example"))

    @patch("databricks_release_check.build_opener")
    def test_authentication_failure_reports_status_without_response_or_token(self, build_opener):
        build_opener.return_value.open.side_effect = HTTPError(
            "https://example.invalid", 401, "mock-secret-value", {}, io.BytesIO(b"raw provider body")
        )
        with self.assertRaises(SystemExit) as raised:
            check_authentication()
        self.assertEqual(str(raised.exception), "Databricks Jobs API authentication probe failed with HTTP 401.")

    @patch("databricks_release_check.build_opener")
    def test_other_host_is_rejected_before_token_is_sent(self, build_opener):
        os.environ["DATABRICKS_HOST"] = "https://example.invalid"
        with self.assertRaisesRegex(SystemExit, "workspace that owns the protected resources"):
            check_authentication()
        build_opener.assert_not_called()


if __name__ == "__main__":
    unittest.main()
