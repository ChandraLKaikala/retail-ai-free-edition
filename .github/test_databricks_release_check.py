"""Exercise release policy without workspace access, credentials, or compute."""

import copy
import io
import json
import os
import tempfile
from pathlib import Path
import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError

from databricks_release_check import (
    PROTECTED_RESOURCES,
    smoke_check,
    NoRedirect,
    check_authentication,
    check_compatibility,
    check_plan,
    check_saved_job_entrypoints,
    check_single_writer,
    check_job_entrypoints,
    check_job_timeouts,
    databricks_get,
    load_release_json,
)


class DeploymentPlanTests(unittest.TestCase):
    def setUp(self):
        self.plan = {
            "plan_version": 3,
            "cli_version": "1.32.0",
            "plan": {
                f"resources.{resource}": {
                    "action": "skip",
                    "remote_state": {
                        field: resource_id,
                        **({"serverless": True, "continuous": False, "channel": "CURRENT"}
                           if resource.startswith("pipelines.") else {}),
                    },
                }
                for resource, (field, resource_id) in PROTECTED_RESOURCES.items()
            },
        }
        self.protected = next(iter(self.plan["plan"]))

    @patch("databricks_release_check.databricks_get")
    def test_summary_binding_alias_rejected_before_live_checks(self, read):
        for resource, (_, identity) in PROTECTED_RESOURCES.items():
            kind, key = resource.split(".", 1)
            resources = {kind: {key: {"id": identity}, "alias": {"id": identity}}}
            with patch.dict(PROTECTED_RESOURCES, {resource: PROTECTED_RESOURCES[resource]}, clear=True):
                with self.subTest(resource=resource), self.assertRaisesRegex(SystemExit, "binding"):
                    smoke_check({"resources": resources}, {})
        read.assert_not_called()

    def test_another_resource_cannot_claim_an_adopted_binding(self):
        for resource, (field, identity) in PROTECTED_RESOURCES.items():
            kind = resource.split(".", 1)[0]
            for state in ({"remote_state": {field: identity}},
                          {"new_state": {"value": {field: identity}}}):
                plan = copy.deepcopy(self.plan)
                plan["plan"][f"resources.{kind}.alias"] = {"action": "update", **state}
                with self.subTest(resource=resource, state=state), self.assertRaisesRegex(SystemExit, "binding"):
                    check_plan(plan)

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

    def test_saved_plan_certifies_protected_pipeline_effective_settings(self):
        pipeline = next(value for key, value in self.plan["plan"].items()
                        if key.startswith("resources.pipelines."))
        stable = {"serverless": True, "continuous": False, "channel": "CURRENT"}
        pipeline["remote_state"].update(stable)
        check_plan(self.plan)

        for action in ("skip", "update"):
            pipeline["action"] = action
            for settings in (
                {"channel": "PREVIEW"}, {"serverless": False},
                {"continuous": True}, {"clusters": [{"label": "default"}]},
            ):
                with self.subTest(action=action, settings=settings):
                    effective = {**stable, **settings}
                    if action == "update":
                        pipeline["remote_state"].update(stable)
                        pipeline["new_state"] = {"value": effective}
                    else:
                        pipeline["remote_state"].update(effective)
                    with self.assertRaisesRegex(SystemExit, "CURRENT runtime channel|triggered and serverless"):
                        check_plan(self.plan)
                    pipeline["remote_state"].update(stable)
                    pipeline["remote_state"].pop("clusters", None)

        pipeline["new_state"] = {"value": stable}
        check_plan(self.plan)
        for missing in (None, {"value": None}, {"value": {}}, {"value": []}):
            with self.subTest(missing=missing):
                pipeline["new_state"] = missing
                with self.assertRaisesRegex(SystemExit, "pipeline settings|triggered and serverless"):
                    check_plan(self.plan)
        # An in-place update can correct an already-drifted remote channel.
        pipeline["remote_state"]["channel"] = "PREVIEW"
        pipeline["new_state"] = {"value": stable}
        check_plan(self.plan)

    def test_additional_warehouse_creation_is_rejected(self):
        self.plan["plan"]["resources.warehouses.extra"] = {"action": "create"}
        with self.assertRaisesRegex(SystemExit, "Additional SQL warehouse"):
            check_plan(self.plan)

    def test_compute_mutations_cannot_pass_the_saved_plan_guard(self):
        for kind, error in (("warehouses", "SQL warehouse"), ("sql_warehouses", "SQL warehouse"),
                            ("clusters", "Classic compute")):
            for action in ("create", "update", "delete", "replace"):
                with self.subTest(kind=kind, action=action):
                    plan = copy.deepcopy(self.plan)
                    plan["plan"][f"resources.{kind}.unexpected"] = {"action": action}
                    with self.assertRaisesRegex(SystemExit, error):
                        check_plan(plan)

    def test_malformed_plan_entries_are_rejected_with_a_clear_guard_error(self):
        for entry in ([], None, {"action": "skip", "remote_state": []},
                      {"action": "skip", "new_state": "bad"}, {"action": ["skip"]}):
            with self.subTest(entry=entry):
                plan = copy.deepcopy(self.plan)
                plan["plan"]["resources.jobs.bad"] = entry
                with self.assertRaisesRegex(SystemExit, "plan entry|plan state|Review required"):
                    check_plan(plan)

    def test_update_cannot_change_the_proposed_protected_job_identity(self):
        protected_key, (identity_key, identity) = next(
            (name, binding) for name, binding in PROTECTED_RESOURCES.items() if name.startswith("jobs.")
        )
        entry = self.plan["plan"][f"resources.{protected_key}"]
        entry.update(action="update", new_state={"value": {identity_key: identity}})
        check_plan(self.plan)
        entry["new_state"]["value"][identity_key] = "different"
        with self.assertRaisesRegex(SystemExit, "changes the protected resource binding"):
            check_plan(self.plan)

    def test_plan_format_and_cli_are_pinned_independently(self):
        for version in (2, 3.0, "3", True, None, 4):
            with self.subTest(plan_version=version), self.assertRaisesRegex(SystemExit, "plan format"):
                check_plan({**self.plan, "plan_version": version})
        for version in ("1.30.0", "1.31.0", "1.32.1", None):
            with self.subTest(cli_version=version), self.assertRaisesRegex(SystemExit, "CLI version"):
                check_plan({**self.plan, "cli_version": version})

    def test_identity_change_flags_must_be_absent_or_literal_false(self):
        for resource, actions in ((self.protected, ("skip", "update")),
                                  ("resources.jobs.other", ("skip", "update", "create"))):
            for action in actions:
                plan = copy.deepcopy(self.plan)
                entry = plan["plan"].setdefault(resource, {})
                entry["action"] = action
                change = {"action": "update", "old": {"changes_id": True}, "new": {}}
                entry["changes"] = {"settings": change}
                check_plan(plan)
                for level, target in (("entry", entry), ("field", change)):
                    target["changes_id"] = False
                    check_plan(plan)
                    for invalid in (True, 0, 1, None, "false", [], {}):
                        target["changes_id"] = invalid
                        with self.subTest(resource=resource, action=action, level=level, value=invalid):
                            with self.assertRaisesRegex(SystemExit, "changes_id"):
                                check_plan(plan)
                    target["changes_id"] = False

    def test_invalid_change_metadata_is_rejected(self):
        for invalid in (None, [], "bad", False, 0):
            for changes in (invalid, {"name": invalid}):
                self.plan["plan"][self.protected]["changes"] = changes
                with self.subTest(changes=changes), self.assertRaisesRegex(SystemExit, "change"):
                    check_plan(self.plan)
        for invalid in ({}, {"action": "update_id"}, {"action": "unknown"},
                        {"action": None}, {"action": False}, {"action": 0}, {"action": []}):
            self.plan["plan"][self.protected]["changes"] = {"name": invalid}
            with self.subTest(descriptor=invalid), self.assertRaisesRegex(SystemExit, "change descriptor"):
                check_plan(self.plan)
        for action in ("skip", "update", "create", "recreate", "delete"):
            self.plan["plan"][self.protected]["changes"] = {"name": {"action": action}}
            check_plan(self.plan)

    def test_invalid_plan_is_rejected(self):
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

    def test_protected_job_requires_explicit_single_writer_limit(self):
        check_single_writer({"max_concurrent_runs": 1}, "jobs.example")
        for value in (None, 0, 2, True, "1"):
            with self.subTest(value=value), self.assertRaisesRegex(SystemExit, "exactly one concurrent"):
                check_single_writer({"max_concurrent_runs": value}, "jobs.example")
        protected_key = next(resource.split(".", 1)[1] for resource in PROTECTED_RESOURCES
                             if resource.startswith("jobs."))
        self.resources["jobs"][protected_key] = {"tasks": [], "max_concurrent_runs": 2}
        with self.assertRaisesRegex(SystemExit, "exactly one concurrent"):
            check_compatibility({"resources": self.resources})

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

    def test_duplicate_environment_or_normalized_package_cannot_hide_a_conflict(self):
        job = self.resources["jobs"]["refresh"]
        job["environments"] = [
            {"environment_key": "ml", "spec": {"dependencies": ["mlflow>=2"]}},
            {"environment_key": "ml", "spec": {"dependencies": ["mlflow==2.22.4"]}},
        ]
        with self.assertRaisesRegex(SystemExit, "duplicate serverless environment"):
            check_compatibility({"resources": self.resources})
        job["environments"] = [
            {"environment_key": "ml", "spec": {"dependencies": ["scikit_learn==1.7.2", "Scikit-Learn==1.6.1"]}},
        ]
        with self.assertRaisesRegex(SystemExit, "Duplicate serverless environment dependency"):
            check_compatibility({"resources": self.resources})
        job["environments"][0]["spec"]["dependencies"] = ["scikit-learn==1.7.2"]
        check_compatibility({"resources": self.resources})

    def test_only_current_pipeline_channel_is_accepted(self):
        pipeline = self.resources["pipelines"]["gold"]
        check_compatibility({"resources": self.resources})
        pipeline["channel"] = "CURRENT"
        check_compatibility({"resources": self.resources})
        for channel in ("PREVIEW", "unknown", "", None, True):
            with self.subTest(channel=channel):
                pipeline["channel"] = channel
                with self.assertRaisesRegex(SystemExit, "CURRENT runtime channel"):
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

    def test_identically_invalid_graph_cannot_pass_by_matching_itself(self):
        for parents in (["validate"], ["unknown"], ["ingest"], ["validate", "validate"], [""]):
            with self.subTest(parents=parents):
                job = copy.deepcopy(self.settings)
                job["tasks"][0]["depends_on"] = [{"task_key": key} for key in parents]
                with self.assertRaises(SystemExit):
                    check_job_timeouts(job, copy.deepcopy(job), "jobs.retail_ai_e2e_job")

    def test_reviewed_deadline_and_retry_envelope(self):
        job = self.settings
        # Longest branch takes 900 + ceil(9239001/1000) + 600 = 10740s.
        job["timeout_seconds"] = 3600
        job["tasks"][0]["min_retry_interval_millis"] = 9239001
        job["tasks"].append({"task_key": "parallel", "timeout_seconds": 600,
                             "depends_on": [{"task_key": "ingest"}]})
        check_job_timeouts(job, copy.deepcopy(job), "jobs.retail_ai_e2e_job")
        for field, value in (("timeout_seconds", 3601), ("min_retry_interval_millis", 9240001),
                             ("max_retries", 2)):
            with self.subTest(field=field):
                changed = copy.deepcopy(job)
                target = changed if field == "timeout_seconds" else changed["tasks"][0]
                target[field] = value
                with self.assertRaises(SystemExit):
                    check_job_timeouts(changed, copy.deepcopy(changed), "jobs.retail_ai_e2e_job")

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

    def test_retry_interval_preserves_api_default_and_rejects_drift(self):
        live = copy.deepcopy(self.settings)
        live["tasks"][0]["min_retry_interval_millis"] = 0
        check_job_timeouts(live, self.settings, "jobs.example")
        for interval in (86_400_000, -1, True, None, "0"):
            with self.subTest(interval=interval):
                live["tasks"][0]["min_retry_interval_millis"] = interval
                with self.assertRaisesRegex(SystemExit, "retry interval"):
                    check_job_timeouts(live, self.settings, "jobs.example")
        self.settings["tasks"][0]["min_retry_interval_millis"] = 1500
        live["tasks"][0]["min_retry_interval_millis"] = 1500
        check_job_timeouts(live, self.settings, "jobs.example")

    def test_explicit_optimization_policy_is_preserved(self):
        self.settings["tasks"][0]["disable_auto_optimization"] = True
        for policy in (False, None, 1, "true"):
            with self.subTest(policy=policy):
                live = copy.deepcopy(self.settings)
                live["tasks"][0]["disable_auto_optimization"] = policy
                with self.assertRaisesRegex(SystemExit, "retry optimization"):
                    check_job_timeouts(live, self.settings, "jobs.example")
        check_job_timeouts(copy.deepcopy(self.settings), self.settings, "jobs.example")
        self.settings["tasks"][0]["disable_auto_optimization"] = False
        live = copy.deepcopy(self.settings)
        del live["tasks"][0]["disable_auto_optimization"]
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
    def test_authentication_does_not_certify_ambiguous_or_oversized_json(self, build_opener):
        response = MagicMock()
        response.status = 200
        build_opener.return_value.open.return_value.__enter__.return_value = response
        for payload in (
            b'{"error_code":"UNAUTHENTICATED"}',
            b'{"jobs":null}',
            b'{"jobs":[{"job_id":9223372036854775808}]}',
            b'{"jobs":[],"has_more":true}',
            b'{"jobs":[],"error":{"message":"denied"}}',
            b'{"jobs":[],"next_page_token":true}',
            b'{"jobs":[{"job_id":true}]}',
            b'{"jobs":[{"job_id":1},{"job_id":2}]}',
            b'{"jobs":[],"has_more":"false"}',
            b'{"jobs":null,"jobs":[]}',
            b'{"jobs":[],"ignored":NaN}',
            b'{"jobs":[]}' + b" " * (1024 * 1024),
        ):
            with self.subTest(payload_size=len(payload)):
                response.read.return_value = payload
                with self.assertRaisesRegex(SystemExit, "authentication response|valid JSON"):
                    check_authentication()
        response.read.assert_called_with(1024 * 1024 + 1)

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


class ProtectedTaskEntryPointTests(unittest.TestCase):
    def setUp(self):
        self.notebook = {
            "task_key": "train",
            "environment_key": "training",
            "notebook_task": {"notebook_path": "/Workspace/Bundle/train"},
        }
        self.pipeline = {
            "task_key": "refresh",
            "pipeline_task": {"pipeline_id": "${resources.pipelines.adopted.id}"},
        }
        self.notebook["timeout_seconds"] = 100
        self.pipeline["timeout_seconds"] = 100
        self.pipeline["depends_on"] = [{"task_key": self.notebook["task_key"]}]
        self.target = {
            "tasks": [self.notebook, self.pipeline], "timeout_seconds": 300,
            "max_concurrent_runs": 1, "queue": {"enabled": True},
        }
        self.target["schedule"] = {
            "pause_status": "UNPAUSED", "quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC",
        }
        self.target["environments"] = [{"environment_key": "training", "spec": {
            "environment_version": "2",
            "dependencies": ["mlflow-skinny==2.22.4", "databricks-sdk==0.174.0"],
        }}]
        self.live = copy.deepcopy(self.target)
        self.live["tasks"][0]["notebook_task"]["source"] = "WORKSPACE"
        self.live["tasks"][1]["pipeline_task"]["pipeline_id"] = "pinned-pipeline"
        patcher = patch("databricks_release_check.PROTECTED_RESOURCES", {
            "jobs.example": ("job_id", "123"),
            "pipelines.adopted": ("pipeline_id", "pinned-pipeline"),
        })
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_environment_drift_is_rejected_in_saved_and_live_payloads(self):
        for entrypoint in ("live", "update", "skip"):
            original = self.target if entrypoint == "update" else self.live
            for mutation in (
                lambda job: job["environments"][0]["spec"].update(environment_version="5"),
                lambda job: job["environments"][0]["spec"].update(dependencies=["mlflow-skinny==3.18.1"]),
                lambda job: job["environments"][0]["spec"].update(base_environment="/Workspace/unreviewed/env.yaml"),
                lambda job: job["environments"][0]["spec"].update(java_dependencies=["/Volumes/unreviewed/test.jar"]),
                lambda job: job.update(environments=[]),
                lambda job: job.update(environments=None),
                lambda job: job["environments"].append(copy.deepcopy(job["environments"][0])),
                lambda job: job["environments"][0].update(environment_key="other"),
                lambda job: job["environments"][0].update(spec=None),
                lambda job: job["environments"][0]["spec"].update(dependencies="mlflow-skinny==2.22.4"),
                lambda job: job["environments"][0]["spec"].update(dependencies=[None]),
                lambda job: job["environments"][0]["spec"].update(dependencies=["same==1", "same==1"]),
                lambda job: job["environments"][0]["spec"].update(environment_version=2),
                lambda job: job["environments"][0]["spec"].update(client="5"),
            ):
                observed = copy.deepcopy(original)
                mutation(observed)
                with self.subTest(entrypoint=entrypoint, observed=observed["environments"]):
                    with self.assertRaisesRegex(SystemExit, "serverless environment"):
                        if entrypoint == "live":
                            check_job_entrypoints(observed, self.target, "jobs.example")
                        else:
                            entry = {"action": entrypoint, "new_state": {"value": observed},
                                     "remote_state": observed}
                            check_saved_job_entrypoints(
                                {"plan": {"resources.jobs.example": entry}},
                                {"resources": {"jobs": {"example": self.target}}},
                            )

    def test_service_defaults_do_not_change_execution_policy(self):
        observed = copy.deepcopy(self.live)
        observed.update(email_notifications={}, webhook_notifications={}, run_as_user_name="derived")
        observed["tasks"][0].update(disabled=False, email_notifications={"on_failure": []})
        check_job_entrypoints(observed, self.target, "jobs.example")

    def test_plan_and_readback_reject_execution_policy_drift(self):
        for phase in ("update", "skip", "live"):
            for change in (
                lambda job: job.update(run_as={"user_name": "other@example.invalid"}),
                lambda job: job.update(trigger={"pause_status": "UNPAUSED"}),
                lambda job: job.update(continuous={"pause_status": "UNPAUSED"}),
                lambda job: job.update(email_notifications={"on_failure": ["other@example.invalid"]}),
                lambda job: job["tasks"][0].update(webhook_notifications={"on_success": [{"id": "other"}]}),
                lambda job: job["tasks"][0].update(disabled=True),
                lambda job: job["tasks"][0].update(disabled=0),
                lambda job: job["tasks"][0].update(condition_task=None),
            ):
                actual = copy.deepcopy(self.target if phase == "update" else self.live)
                change(actual)
                with self.subTest(phase=phase, change=change), self.assertRaises(SystemExit):
                    if phase == "live":
                        check_job_entrypoints(actual, self.target, "jobs.example")
                    else:
                        entry = {"action": phase, "new_state": {"value": actual}, "remote_state": actual}
                        check_saved_job_entrypoints({"plan": {"resources.jobs.example": entry}},
                                                    {"resources": {"jobs": {"example": self.target}}})

    def test_environment_defaults_order_and_legacy_client_alias_are_equivalent(self):
        self.target["environments"].append({
            "environment_key": "other",
            "spec": {"environment_version": "2"},
        })
        observed = copy.deepcopy(self.target)
        observed["environments"].reverse()
        observed["environments"][0]["spec"]["dependencies"] = []
        observed["environments"][0]["spec"]["java_dependencies"] = []
        training = observed["environments"][1]["spec"]
        training["dependencies"].reverse()
        training["client"] = training.pop("environment_version")
        check_job_entrypoints(observed, self.target, "jobs.example", saved_plan=True)
        training["environment_version"] = training["client"]
        check_job_entrypoints(observed, self.target, "jobs.example", saved_plan=True)

    def test_job_without_explicit_environments_preserves_notebook_environment(self):
        target = copy.deepcopy(self.target)
        target.pop("environments")
        target["tasks"][0].pop("environment_key")
        observed = copy.deepcopy(target)
        observed["environments"] = []
        check_job_entrypoints(observed, target, "jobs.example", saved_plan=True)
        target["tasks"][0]["environment_key"] = "undeclared"
        observed["tasks"][0]["environment_key"] = "undeclared"
        with self.assertRaisesRegex(SystemExit, "serverless environment"):
            check_job_entrypoints(observed, target, "jobs.example", saved_plan=True)

    def test_live_accepts_api_defaults_and_resolved_pipeline(self):
        check_job_entrypoints(self.live, self.target, "jobs.example")
        self.live["tasks"].reverse()
        check_job_entrypoints(self.live, self.target, "jobs.example")

    def test_live_rejects_same_task_keys_with_different_executable_targets(self):
        for mutation in (
            lambda tasks: tasks[0]["notebook_task"].update(notebook_path="/Workspace/Other/train"),
            lambda tasks: tasks[0]["notebook_task"].update(source="GIT"),
            lambda tasks: tasks[0].update(environment_key="other"),
            lambda tasks: tasks[0].update(pipeline_task={"pipeline_id": "pinned-pipeline"}),
            lambda tasks: tasks[1]["pipeline_task"].update(pipeline_id="other"),
            lambda tasks: tasks[1]["pipeline_task"].update(pipeline_id="${resources.pipelines.adopted.id}"),
            lambda tasks: tasks[1]["pipeline_task"].update(full_refresh=True),
        ):
            observed = copy.deepcopy(self.live)
            mutation(observed["tasks"])
            with self.assertRaisesRegex(SystemExit, "Live job task entry point"):
                check_job_entrypoints(observed, self.target, "jobs.example")

    def test_saved_job_dependencies_retries_and_timeouts_are_checked_before_apply(self):
        config = {"resources": {"jobs": {"example": self.target}}}
        for action in ("update", "skip"):
            for job_change, task_change in (
                ({"timeout_seconds": 500}, {}),
                ({"max_concurrent_runs": 2}, {}),
                ({"queue": {"enabled": False}}, {}),
                ({}, {"timeout_seconds": 200}),
                ({}, {"max_retries": 20}),
                ({}, {"run_if": "ALL_DONE"}),
                ({}, {"depends_on": []}),
                ({}, {"retry_on_timeout": True}),
                ({}, {"min_retry_interval_millis": 86_400_000}),
            ):
                with self.subTest(action=action, job_change=job_change, task_change=task_change):
                    observed = copy.deepcopy(self.target if action == "update" else self.live)
                    plan = {"plan": {"resources.jobs.example": {
                        "action": action, "new_state": {"value": observed}, "remote_state": observed,
                    }}}
                    check_saved_job_entrypoints(plan, config)
                    observed.update(job_change)
                    observed["tasks"][1].update(task_change)
                    with self.assertRaisesRegex(SystemExit, "timeout|concurrent|concurrency|queue|dependencies|retry"):
                        check_saved_job_entrypoints(plan, config)

    def test_saved_job_schedule_is_checked_before_apply(self):
        config = {"resources": {"jobs": {"example": self.target}}}
        for action in ("update", "skip"):
            observed = copy.deepcopy(self.target if action == "update" else self.live)
            plan = {"plan": {"resources.jobs.example": {
                "action": action, "new_state": {"value": observed}, "remote_state": observed,
            }}}
            check_saved_job_entrypoints(plan, config)
            schedule = observed["schedule"]
            for broken in (
                None,
                {**schedule, "pause_status": "PAUSED"},
                {**schedule, "quartz_cron_expression": "0 0 8 * * ?"},
                {**schedule, "timezone_id": "America/Chicago"},
                {"pause_status": "UNPAUSED"},
            ):
                with self.subTest(action=action, schedule=broken):
                    observed["schedule"] = broken
                    with self.assertRaisesRegex(SystemExit, "job schedule"):
                        check_saved_job_entrypoints(plan, config)

    def test_notebook_parameters_are_checked_in_plan_and_live_settings(self):
        self.target["tasks"][0]["notebook_task"]["base_parameters"] = {
            "catalog": "workspace", "run_id": "{{job.run_id}}",
        }
        self.live["tasks"][0]["notebook_task"]["base_parameters"] = {
            "run_id": "{{job.run_id}}", "catalog": "workspace",
        }
        for saved_plan in (False, True):
            def check(observed):
                if saved_plan:
                    plan = {"plan": {"resources.jobs.example": {
                        "action": "update", "new_state": {"value": observed},
                    }}}
                    config = {"resources": {"jobs": {"example": self.target}}}
                    return check_saved_job_entrypoints(plan, config)
                return check_job_entrypoints(observed, self.target, "jobs.example")
            observed = copy.deepcopy(self.target if saved_plan else self.live)
            check(observed)
            for parameters in (
                None,
                {"catalog": "workspace"},
                {"catalog": "other", "run_id": "{{job.run_id}}"},
                {"catalog": "workspace", "run_id": "42"},
                {"catalog": "workspace", "run_id": "{{job.run_id}}", "reset": "true"},
                ["workspace", "{{job.run_id}}"],
            ):
                with self.subTest(saved_plan=saved_plan, parameters=parameters):
                    observed["tasks"][0]["notebook_task"]["base_parameters"] = parameters
                    with self.assertRaisesRegex(SystemExit, "task entry point"):
                        check(observed)

    def test_saved_plan_checks_the_payload_that_will_be_applied(self):
        for action, key in (("update", "new_state"), ("skip", "remote_state")):
            with self.subTest(action=action):
                observed = copy.deepcopy(self.target if action == "update" else self.live)
                payload = {"value": observed} if action == "update" else observed
                entry = {"action": action, key: payload}
                config = {"resources": {"jobs": {"example": self.target}}}
                plan = {"plan": {"resources.jobs.example": entry}}
                check_saved_job_entrypoints(plan, config)
                observed["tasks"][0]["notebook_task"]["notebook_path"] = "/Workspace/Other/train"
                with self.assertRaisesRegex(SystemExit, "Saved plan task entry point"):
                    check_saved_job_entrypoints(plan, config)
                del entry[key]
                with self.assertRaisesRegex(SystemExit, "Saved plan task entry point"):
                    check_saved_job_entrypoints(plan, config)


class LiveIdentityTests(unittest.TestCase):
    @patch("databricks_release_check.subprocess.run")
    def test_readback_requires_exact_resource_and_valid_shape(self, run):
        for kind, identity, response in (
            ("jobs", "123", {"job_id": 123, "settings": {}}),
            ("pipelines", "pipe-id", {"pipeline_id": "pipe-id", "spec": {}}),
            ("apps", "bound-app", {"name": "bound-app"}),
        ):
            run.return_value.stdout = json.dumps(response)
            self.assertEqual(databricks_get(kind, identity), response)
        for text in ('{"job_id":999,"settings":{}}', '{"job_id":123,"settings":null}',
                     '{"job_id":123,"job_id":123,"settings":{}}', '[]', 'not-json'):
            run.return_value.stdout = text
            with self.subTest(text=text), self.assertRaisesRegex(SystemExit, "Databricks"):
                databricks_get("jobs", "123")

    @patch("databricks_release_check.subprocess.run")
    def test_error_or_partial_page_does_not_certify_readback(self, run):
        response = {"job_id": 123, "settings": {}}
        for marker in ({"error_code": "ERROR"}, {"error": {"message": "fixture"}},
                       {"next_page_token": "more"}, {"prev_page_token": "prior"}, {"has_more": True}):
            run.return_value.stdout = json.dumps(dict(response, **marker))
            with self.subTest(marker=marker), self.assertRaises(SystemExit):
                databricks_get("jobs", "123")
        run.return_value.stdout = json.dumps(dict(response, next_page_token="", has_more=False))
        self.assertEqual(databricks_get("jobs", "123")["job_id"], 123)


class StrictReleaseJsonTests(unittest.TestCase):
    def test_release_evidence_rejects_nested_exponent_overflow(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "release.json"
            for literal in ("1e309", "-1e309"):
                with self.subTest(literal=literal):
                    path.write_text('{"nested": [{"value": ' + literal + '}]}')
                    with self.assertRaisesRegex(SystemExit, "Invalid or oversized"):
                        load_release_json(path)
            path.write_text('{"nested": [{"value": 1e308}]}')
            self.assertEqual(load_release_json(path)["nested"][0]["value"], 1e308)

    def test_rejects_ambiguous_or_oversized_release_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            path.write_text('{"plan":{"action":"skip"}}', encoding="utf-8")
            self.assertEqual(load_release_json(path), {"plan": {"action": "skip"}})
            for raw in (b'{"action":"delete","action":"skip"}', b'{"x":NaN}',
                        b'{"x":Infinity}', b'[]', b'\xff', b'{"missing":'):
                path.write_bytes(raw)
                with self.subTest(raw=raw), self.assertRaisesRegex(SystemExit, "release JSON evidence"):
                    load_release_json(path)
            path.write_bytes(b'{"large":"payload"}')
            with self.assertRaisesRegex(SystemExit, "oversized"):
                load_release_json(path, max_bytes=4)

class ExactTimeoutTests(unittest.TestCase):
    def test_exact_positive_timeout_and_task_set_required(self):
        planned = {"timeout_seconds": 3600, "tasks": [{"task_key": "work", "timeout_seconds": 900}]}
        check_job_timeouts(planned, copy.deepcopy(planned), "jobs.example")
        for observed in (
            {**planned, "timeout_seconds": 0}, {**planned, "timeout_seconds": True},
            {**planned, "tasks": []},
            {**planned, "tasks": planned["tasks"] * 2},
            {**planned, "tasks": planned["tasks"] + [{"task_key": "extra", "timeout_seconds": 900}]},
            {**planned, "tasks": [{"task_key": "work", "timeout_seconds": 0}]},
            {**planned, "tasks": [{"task_key": "work", "timeout_seconds": 900, "retry_on_timeout": True}]},
        ):
            with self.subTest(observed=observed), self.assertRaisesRegex(SystemExit, "timeout"):
                check_job_timeouts(observed, planned, "jobs.example")
        with self.assertRaisesRegex(SystemExit, "timeout"):
            check_job_timeouts({**planned, "timeout_seconds": 0}, {**planned, "timeout_seconds": 0}, "jobs.example")



class ProviderDefaultTests(unittest.TestCase):
    def test_omitted_zero_retries_match_an_explicit_zero(self):
        expected = {"timeout_seconds": 30,
                    "tasks": [{"task_key": "one", "timeout_seconds": 15, "max_retries": 0}]}
        live = copy.deepcopy(expected)
        del live["tasks"][0]["max_retries"]
        check_job_timeouts(live, expected, "jobs.demo")
        live["tasks"][0]["max_retries"] = False
        with self.assertRaisesRegex(SystemExit, "retry count"):
            check_job_timeouts(live, expected, "jobs.demo")


class EffectiveServerlessPolicyTests(unittest.TestCase):
    def test_malformed_queue_fails_closed_with_policy_message(self):
        settings = {"timeout_seconds": 60, "queue": {"enabled": True}, "tasks": [
            {"task_key": "example", "timeout_seconds": 30},
        ]}
        for value in (None, [], "true"):
            with self.subTest(value=value), self.assertRaisesRegex(SystemExit, "queue"):
                check_job_timeouts(dict(settings, queue=value), settings, "jobs.example")

    def test_boolean_parallelism_is_not_one_concurrent_run(self):
        settings = {"timeout_seconds": 60, "max_concurrent_runs": 1, "tasks": [
            {"task_key": "example", "timeout_seconds": 30},
        ]}
        with self.assertRaisesRegex(SystemExit, "concurrency"):
            check_job_timeouts(dict(settings, max_concurrent_runs=True), settings, "jobs.example")

    def test_bundle_rejects_nested_classic_compute_before_deployment(self):
        payload = {"new_cluster": {"spark_version": "fixture"}}
        for _ in range(2):
            payload = {"task_key": "outer", "for_each_task": {"task": payload}}
        config = {"resources": {"jobs": {"example": {"tasks": [payload]}}}}
        with self.assertRaisesRegex(SystemExit, "serverless compute"):
            check_compatibility(config)

    def test_live_job_cannot_override_notebook_source_or_environment(self):
        job = {"tasks": [{"task_key": "step", "notebook_task": {"notebook_path": "reviewed"}}]}
        for target, addition in (
            ("job", {"git_source": {"git_url": "https://example.invalid/other"}}),
            ("job", {"parameters": [{"name": "catalog", "default": "different"}]}),
            ("job", {"job_clusters": [{"job_cluster_key": "unexpected"}]}),
            ("task", {"existing_cluster_id": "different"}),
            ("task", {"libraries": [{"pypi": {"package": "unreviewed"}}]}),
        ):
            observed = copy.deepcopy(job)
            (observed if target == "job" else observed["tasks"][0]).update(addition)
            with self.subTest(addition=addition), self.assertRaisesRegex(SystemExit, "entry point"):
                check_job_entrypoints(observed, job, "jobs.example")

    def test_lakeflow_task_never_silently_adopts_refresh_overrides(self):
        job = {"tasks": [{"task_key": "step", "pipeline_task": {"pipeline_id": "reviewed"}}]}
        for added in ({"refresh_selection": ["table"]}, {"full_refresh": "false"}, {"reset_checkpoint_selection": ["table"]}):
            observed = copy.deepcopy(job)
            observed["tasks"][0]["pipeline_task"].update(added)
            with self.subTest(added=added), self.assertRaisesRegex(SystemExit, "entry point"):
                check_job_entrypoints(observed, job, "jobs.example")


if __name__ == "__main__":
    unittest.main()
