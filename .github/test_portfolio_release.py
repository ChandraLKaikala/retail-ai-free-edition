"""Guard the only mutation path and exercise commit/evidence failure behavior."""

from copy import deepcopy
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

import yaml

import portfolio_release as release

ROOT = Path(__file__).resolve().parents[1]
PINS = {
    "actions/checkout": "d23441a48e516b6c34aea4fa41551a30e30af803",
    "actions/setup-python": "ece7cb06caefa5fff74198d8649806c4678c61a1",
    "actions/upload-artifact": "ea165f8d65b6e75b540449e92b4886f43607fa02",
}
CONDITIONS = {
    "release-core": """github.ref == 'refs/heads/main' && github.event_name == 'workflow_dispatch' &&
        inputs.operation != 'monitor' && vars.DATABRICKS_DEPLOY_LOCKED != 'true' &&
        (inputs.operation == 'plan' || vars.PORTFOLIO_DEPLOY_ENABLED == 'true')""",
    "optional-app": """github.ref == 'refs/heads/main' && github.event_name == 'workflow_dispatch' &&
        inputs.operation == 'deploy' && inputs.project == 'retail' && inputs.deploy_app == true &&
        needs.release-core.result == 'success' && needs.release-core.outputs.core_ready == 'true' &&
        vars.PORTFOLIO_DEPLOY_ENABLED == 'true' && vars.DATABRICKS_DEPLOY_LOCKED != 'true'""",
    "monitor": """github.ref == 'refs/heads/main' && github.event_name == 'workflow_dispatch' &&
        inputs.operation == 'monitor'""",
}


def check_coordinator(workflow):
    if set(workflow["on"]) != {"workflow_dispatch"}:
        raise ValueError("Coordinator only accepts manual main releases")
    if workflow.get("permissions") != {"contents": "read", "actions": "read"}:
        raise ValueError("Coordinator permissions must remain read-only")
    if workflow.get("concurrency") != {"group": "databricks-shared-workspace-release", "cancel-in-progress": "false"}:
        raise ValueError("One unconditional coordinator mutex must cover core and App")
    inputs = workflow["on"]["workflow_dispatch"]["inputs"]
    if (inputs["operation"]["options"] != ["plan", "deploy", "monitor"]
            or inputs["project"]["options"] != list(release.PROJECTS)
            or inputs["deploy_app"].get("default") != "false"):
        raise ValueError("Invalid coordinator operation/project/App opt-in contract")
    if set(workflow["jobs"]) != set(CONDITIONS):
        raise ValueError("Unknown privileged coordinator job")
    for name, job in workflow["jobs"].items():
        if job.get("if", "").split() != CONDITIONS[name].split():
            raise ValueError("Coordinator job condition changed its main, source, lock, or App gate")
        if (job.get("environment") != "databricks-free" or "env" in job
                or "permissions" in job or "uses" in job or "concurrency" in job):
            raise ValueError("Coordinator must scope credentials to a protected shell step")
        if name == "optional-app" and job.get("needs") != "release-core":
            raise ValueError("Optional App must depend on the successful core result")
        checkouts = secrets = artifacts = 0
        for step in job["steps"]:
            action = step.get("uses", "")
            if action:
                if action not in {key + "@" + value for key, value in PINS.items()}:
                    raise ValueError("Unreviewed or unpinned coordinator action")
                if action.startswith("actions/checkout@"):
                    checkouts += 1
                    if step.get("with") != {"persist-credentials": "false", "ref": "${{ github.sha }}"}:
                        raise ValueError("Coordinator checkout must use its exact trigger commit")
                if action.startswith("actions/upload-artifact@"):
                    artifacts += 1
                    if (step.get("if") != "always()" or step.get("with", {}).get("path")
                            != "${{ runner.temp }}/release-evidence/*.json"):
                        raise ValueError("Only sanitized evidence may be uploaded on every outcome")
            run = step.get("run", "")
            if "${{" in run:
                raise ValueError("Workflow values must enter shell commands through quoted environment variables")
            text = json.dumps(step)
            if re.search(r"\bsecrets\b", text, re.I):
                secrets += 1
                env = step.get("env", {})
                expected = {"DATABRICKS_HOST": "${{ secrets.DATABRICKS_HOST }}",
                            "DATABRICKS_TOKEN": "${{ secrets.DATABRICKS_TOKEN }}"}
                if action or any(env.get(key) != value for key, value in expected.items()):
                    raise ValueError("Only the protected first-party shell step may receive credentials")
                remainder = {**step, "env": {key: value for key, value in env.items() if key not in expected}}
                if re.search(r"\bsecrets\b", json.dumps(remainder), re.I):
                    raise ValueError("Unexpected credential exposure")
                expected_command = {"release-core": "python .github/portfolio_release.py core",
                                    "optional-app": "python .github/portfolio_release.py app",
                                    "monitor": "python .github/portfolio_monitor.py"}[name]
                if not run.startswith(expected_command):
                    raise ValueError("Credentials may only reach the reviewed coordinator command")
        if (checkouts, secrets, artifacts) != (1, 1, 1):
            raise ValueError("Each coordinator job needs one checkout, credential step, and evidence artifact")


class CoordinatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.load((ROOT / ".github/workflows/portfolio-release.yml").read_text(), Loader=yaml.BaseLoader)

    def test_coordinator_workflow(self):
        check_coordinator(self.workflow)

    def test_rejects_mutex_and_app_gate_bypasses(self):
        workflow = deepcopy(self.workflow)
        workflow["concurrency"]["group"] += "-${{ inputs.project }}"
        with self.assertRaisesRegex(ValueError, "mutex"):
            check_coordinator(workflow)
        workflow = deepcopy(self.workflow)
        workflow["jobs"]["optional-app"]["if"] = "success()"
        with self.assertRaisesRegex(ValueError, "condition"):
            check_coordinator(workflow)

    def test_rejects_untrusted_trigger_credentials_and_artifacts(self):
        for mutate in (lambda w: w["on"].update(pull_request_target={}),
                       lambda w: w["permissions"].update(contents="write"),
                       lambda w: w["jobs"]["release-core"]["steps"][-1]["with"].update(path="**/*"),
                       lambda w: w["jobs"]["monitor"].update(env={"TOKEN": "${{ secrets.DATABRICKS_TOKEN }}"})):
            workflow = deepcopy(self.workflow)
            mutate(workflow)
            with self.assertRaises(ValueError):
                check_coordinator(workflow)

    def test_public_reads_do_not_receive_workspace_credentials(self):
        with patch.dict(os.environ, {"GH_TOKEN": "github-placeholder", "GITHUB_TOKEN": "github-placeholder",
                                     "DATABRICKS_TOKEN": "workspace-placeholder", "DATABRICKS_HOST": "workspace-placeholder"}):
            self.assertNotIn("DATABRICKS_TOKEN", release.environment("github"))
            self.assertNotIn("GH_TOKEN", release.environment("databricks"))
            self.assertNotIn("GITHUB_TOKEN", release.environment("databricks"))
            self.assertNotIn("DATABRICKS_HOST", release.environment("local"))
            self.assertNotIn("GH_TOKEN", release.environment("local"))

    def test_exact_source_sha_reaches_model_receipts(self):
        self.assertEqual(release.environment("databricks", "retail", "b" * 40)["BUNDLE_VAR_deployment_commit"], "b" * 40)
        self.assertEqual(release.environment("databricks", "careflow", "b" * 40)["BUNDLE_VAR_model_code_revision"], "b" * 40)

    def test_sibling_release_requires_successful_coordinator_ci_too(self):
        with patch.dict(os.environ, {"GITHUB_SHA": "a" * 40}), \
             patch.object(release, "validation_run", side_effect=[{"run_id": 12}, ValueError("coordinator CI failed")]) as validate:
            with self.assertRaisesRegex(ValueError, "coordinator CI"):
                release.verify_validations("careflow", "b" * 40)
            self.assertEqual(validate.call_args_list[1].args, ("retail", "a" * 40))

    def test_ambiguous_json_responses_fail_closed(self):
        for raw in ('{"path":"first","path":"second"}', '{"value":NaN}', '[]'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                release.strict_json(raw)

    def test_rejected_source_has_failure_evidence_before_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "source.json"
            argv = ["portfolio_release.py", "prepare", "--project", "retail", "--sha", "a" * 40,
                    "--source-dir", str(Path(directory) / "source"), "--evidence", str(evidence)]
            with patch("sys.argv", argv), patch.dict(os.environ, {}, clear=True), \
                 patch.object(release, "prepare", side_effect=ValueError("source CI failed")):
                with self.assertRaises(SystemExit):
                    release.main()
            self.assertEqual(json.loads(evidence.read_text())["stages"]["source_validation"]["status"], "failed")

    def test_authentication_failure_is_a_separate_stage(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "core.json"
            with patch.object(release, "check_context"), patch.object(release, "verify_checkout"), \
                 patch.object(release, "verify_current_source"), patch.object(release, "verify_validations", return_value={}), \
                 patch.object(release, "command", side_effect=RuntimeError("authentication failed")), \
                 patch.dict(os.environ, {}, clear=True):
                with self.assertRaises(RuntimeError):
                    release.execute(Path(directory), "retail", "b" * 40, "deploy", evidence)
            stages = json.loads(evidence.read_text())["stages"]
            self.assertEqual(stages["workspace_authentication"]["status"], "failed")
            self.assertEqual(stages["plan"]["status"], "not_run")

    def test_context_and_opt_in_are_fail_closed(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            release.check_context(mutating=True)
        values = {"GITHUB_REPOSITORY": release.COORDINATOR, "GITHUB_REF": "refs/heads/main",
                  "GITHUB_EVENT_NAME": "workflow_dispatch",
                  "GITHUB_WORKFLOW_REF": f"{release.COORDINATOR}/{release.WORKFLOW}@refs/heads/main"}
        with patch.dict(os.environ, values, clear=True):
            release.check_context()
            with self.assertRaises(ValueError):
                release.check_context(mutating=True)

    def test_latest_exact_ci_validation_is_required(self):
        source = release.PROJECTS["careflow"]
        sha = "b" * 40
        run = {"id": 10, "run_attempt": 2, "head_branch": "main", "head_sha": sha, "event": "push", "status": "completed", "conclusion": "success",
               "path": ".github/workflows/careflow360-static-checks.yml", "head_repository": {"full_name": source["repository"]}}
        jobs = lambda *_: [{"name": "static-validation", "status": "completed", "conclusion": "success"}]
        self.assertEqual(release.accepted_validation(source, sha, [run], jobs)["run_attempt"], 2)
        for change in ({"head_branch": "fix/example"}, {"run_attempt": True}, {"head_sha": "c" * 40}, {"event": "workflow_dispatch"}, {"status": "in_progress"},
                       {"head_repository": {"full_name": "untrusted/fork"}}, {"path": ".github/workflows/other.yml"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                release.accepted_validation(source, sha, [{**run, **change}], jobs)
        with self.assertRaisesRegex(ValueError, "Latest"):
            release.accepted_validation(source, sha, [run, {**run, "id": 11, "conclusion": "failure"}], jobs)

    def test_readback_failure_preserves_successful_core_mutation_evidence(self):
        def fake_command(args, **kwargs):
            if "smoke" in args:
                raise RuntimeError("readback failed")
            if "summary" in args:
                return json.dumps({"workspace": {"file_path": "/Workspace/example"}})
            return "{}"
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "core.json"
            with patch.object(release, "check_context"), patch.object(release, "verify_checkout"), \
                 patch.object(release, "verify_current_source"), patch.object(release, "verify_validations", return_value={"source_validation_run": {"run_id": 123, "run_attempt": 1}}), \
                 patch.object(release, "command", side_effect=fake_command), patch.dict(os.environ, {}, clear=True):
                with self.assertRaises(RuntimeError):
                    release.execute(Path(directory), "retail", "b" * 40, "deploy", evidence)
            record = json.loads(evidence.read_text())
            self.assertEqual(record["stages"]["core_deployment"]["status"], "passed")
            self.assertEqual(record["stages"]["core_readback"]["status"], "failed")
            self.assertEqual(record["stages"]["optional_app"]["status"], "not_run")
            self.assertEqual(record["stages"]["model_acceptance"]["status"], "not_run")


if __name__ == "__main__":
    unittest.main()
