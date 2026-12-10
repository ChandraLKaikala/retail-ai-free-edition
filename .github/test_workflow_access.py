"""Keep untrusted CI separate from credentials for the adopted bundle."""
from copy import deepcopy
from pathlib import Path
import re
import json
import unittest

import yaml


REVIEWED_ACTIONS = {"actions/checkout", "actions/setup-python", "actions/setup-java", "actions/upload-artifact"}


def references_secrets(value):
    if isinstance(value, dict):
        return any(references_secrets(item) for item in value.values())
    if isinstance(value, list):
        return any(references_secrets(item) for item in value)
    return isinstance(value, str) and any(
        re.search(r"\bsecrets\b", expression, re.I)
        for expression in re.findall(r"\$\{\{(.*?)\}\}", value, re.S)
    )


def check_workflow(workflow):
    if set(workflow["on"]) != {"push", "pull_request", "workflow_dispatch"}:
        raise ValueError("Only main push, pull request, and manual release events are allowed")
    if workflow["on"]["pull_request"].get("branches") != ["main"]:
        raise ValueError("Pull requests must target main")
    if workflow.get("permissions") != {"contents": "read"}:
        raise ValueError("Workflow must request read-only contents permission")

    options = workflow["on"]["workflow_dispatch"]["inputs"]["operation"]["options"]
    if options != ["status", "plan"]:
        raise ValueError("Repository workflows must not offer direct deployment")
    secret_consumers = []
    for name, job in workflow["jobs"].items():
        if "permissions" in job or "uses" in job:
            raise ValueError(f"{name} must inherit permissions and declare its own steps")
        if references_secrets({key: value for key, value in job.items() if key != "steps"}):
            raise ValueError(f"{name} must scope secrets to an individual step")
        if name == "deploy-databricks":
            if job.get("environment") != "databricks-free":
                raise ValueError("Release must use the protected Databricks environment")
            validation_job = job.get("needs")
            if validation_job not in workflow["jobs"] or validation_job == name:
                raise ValueError("Release must depend on a separate validation job")
            expected_condition = f"""
                !cancelled() && github.ref == 'refs/heads/main' &&
                github.event_name == 'workflow_dispatch' &&
                (inputs.operation == 'status' ||
                 (inputs.operation == 'plan' && needs.{validation_job}.result == 'success' &&
                  vars.DATABRICKS_DEPLOY_LOCKED != 'true'))
            """
            if job.get("if", "").split() != expected_condition.split():
                raise ValueError("Release condition must enforce the main ref, CI result and lock")
        elif "environment" in job:
            raise ValueError(f"{name} must not have access to an environment")

        checkouts = [step for step in job["steps"] if step.get("uses", "").startswith("actions/checkout@")]
        if len(checkouts) != 1:
            raise ValueError("Each CI job must have exactly one source checkout")
        for step in job["steps"]:
            action = step.get("uses")
            if re.search(r"\b(?:bundle|apps)\s+(?:deploy|start|run)\b", step.get("run", "")):
                raise ValueError("All mutations must enter the shared coordinator")
            if action and action.startswith("actions/upload-artifact@"):
                if (step.get("with", {}).get("path") != "${{ runner.temp }}/release-evidence/*.json"
                        or step.get("if") != "always()"):
                    raise ValueError("Only sanitized evidence may be retained, including on failure")
            if action and not re.fullmatch(r"[\w.-]+/[\w./-]+@[a-f0-9]{40}", action):
                raise ValueError(f"Action must be pinned to a full commit: {action}")
            if action and action.split("@", 1)[0] not in REVIEWED_ACTIONS:
                raise ValueError("Workflow action is pinned but not reviewed")
            if action and action.startswith("actions/checkout@"):
                options = step.get("with", {})
                if options.get("persist-credentials") != "false":
                    raise ValueError("Checkout must disable credential persistence")
                allowed = {"persist-credentials", "fetch-depth", "ref"}
                if set(options) - allowed:
                    raise ValueError("Checkout must not redirect to another repository, path or credential")
                if name == "deploy-databricks":
                    if options.get("ref") != "${{ github.sha }}":
                        raise ValueError("Release checkout must use the exact triggering commit")
                elif options.get("ref") is not None or options.get("fetch-depth") != "0":
                    raise ValueError("Validation must scan the triggering checkout and its reachable history")
            env = step.get("env", {})
            if references_secrets(step):
                secret_consumers.append(name)
                expected = {
                    "DATABRICKS_HOST": "${{ secrets.DATABRICKS_HOST }}",
                    "DATABRICKS_TOKEN": "${{ secrets.DATABRICKS_TOKEN }}",
                }
                if any(env.get(key) != expression for key, expression in expected.items()):
                    raise ValueError("Release credentials must come from the expected secret expressions")
                other_fields = {key: value for key, value in step.items() if key != "env"}
                other_env = {key: value for key, value in env.items() if key not in expected}
                if references_secrets(other_fields) or references_secrets(other_env):
                    raise ValueError("Secret expressions may only populate the declared env keys")
                if action or "run" not in step:
                    raise ValueError("Release credentials may only enter a first-party shell step")
    if secret_consumers != ["deploy-databricks"]:
        raise ValueError("Exactly one protected deployment step must receive credentials")


class WorkflowAccessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflows = Path(__file__).resolve().parent / "workflows"
        paths = sorted([*workflows.glob("*.yml"), *workflows.glob("*.yaml")])
        marker = json.loads((workflows.parent / "portfolio-target.json").read_text())
        expected = {"careflow360-static-checks.yml"} if marker["project"] == "careflow" else {"static-checks.yml"}
        if marker["project"] == "retail":
            expected.add("portfolio-release.yml")
        if {path.name for path in paths} != expected:
            raise ValueError("Review newly added workflows before allowing them in CI")
        source_path = next(path for path in paths if path.name != "portfolio-release.yml")
        cls.workflow = yaml.load(source_path.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)

    def test_tracked_workflow(self):
        check_workflow(self.workflow)

    def test_rejects_untrusted_trigger(self):
        workflow = deepcopy(self.workflow)
        workflow["on"]["pull_request_target"] = {"branches": ["main"]}
        with self.assertRaisesRegex(ValueError, "events"):
            check_workflow(workflow)

    def test_rejects_lock_bypass(self):
        workflow = deepcopy(self.workflow)
        release = workflow["jobs"]["deploy-databricks"]
        release["if"] = release["if"].replace("vars.DATABRICKS_DEPLOY_LOCKED != 'true'", "true")
        with self.assertRaisesRegex(ValueError, "lock"):
            check_workflow(workflow)

    def test_rejects_write_permission(self):
        workflow = deepcopy(self.workflow)
        workflow["permissions"]["contents"] = "write"
        with self.assertRaisesRegex(ValueError, "read-only"):
            check_workflow(workflow)

    def test_rejects_credential_persistence(self):
        workflow = deepcopy(self.workflow)
        job = workflow["jobs"]["deploy-databricks"]
        job["steps"][0]["with"]["persist-credentials"] = "true"
        with self.assertRaisesRegex(ValueError, "persistence"):
            check_workflow(workflow)

    def test_rejects_release_source_substitution(self):
        for key, value in (("ref", "other-branch"), ("repository", "other/repository"),
                           ("path", "other-source"), ("token", "other-token")):
            workflow = deepcopy(self.workflow)
            job = workflow["jobs"]["deploy-databricks"]
            job["steps"][0]["with"][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "Checkout|checkout"):
                check_workflow(workflow)

    def test_rejects_duplicate_checkout_or_shallow_validation_history(self):
        workflow = deepcopy(self.workflow)
        job = next(job for name, job in workflow["jobs"].items() if name != "deploy-databricks")
        job["steps"][0]["with"]["fetch-depth"] = "1"
        with self.assertRaisesRegex(ValueError, "reachable history"):
            check_workflow(workflow)
        job["steps"][0]["with"]["fetch-depth"] = "0"
        job["steps"].append(deepcopy(job["steps"][0]))
        with self.assertRaisesRegex(ValueError, "exactly one"):
            check_workflow(workflow)

    def test_rejects_secret_in_validation(self):
        workflow = deepcopy(self.workflow)
        job = next(job for name, job in workflow["jobs"].items() if name != "deploy-databricks")
        job["steps"].append({"run": "echo ${{ secrets.DATABRICKS_TOKEN }}"})
        with self.assertRaisesRegex(ValueError, "credentials"):
            check_workflow(workflow)

    def test_rejects_unreviewed_even_if_pinned_action(self):
        workflow = deepcopy(self.workflow)
        validation = next(job for name, job in workflow["jobs"].items() if name != "deploy-databricks")
        validation["steps"].append({"uses": "third-party/unknown@" + "a" * 40})
        with self.assertRaisesRegex(ValueError, "not reviewed"):
            check_workflow(workflow)

    def test_rejects_indirect_or_case_varied_secret_context(self):
        workflow = deepcopy(self.workflow)
        validation = next(job for name, job in workflow["jobs"].items() if name != "deploy-databricks")
        validation["steps"].append({"run": "echo ${{ format('{0}', SECRETS) }}"})
        with self.assertRaisesRegex(ValueError, "credentials"):
            check_workflow(workflow)
        workflow = deepcopy(self.workflow)
        release = workflow["jobs"]["deploy-databricks"]
        release["env"] = {"PROBE": "${{ toJSON(SeCrEtS) }}"}
        with self.assertRaisesRegex(ValueError, "scope secrets"):
            check_workflow(workflow)

    def test_rejects_unpinned_action(self):
        workflow = deepcopy(self.workflow)
        workflow["jobs"]["deploy-databricks"]["steps"][0]["uses"] = "actions/checkout@v6"
        with self.assertRaisesRegex(ValueError, "pinned"):
            check_workflow(workflow)


if __name__ == "__main__":
    unittest.main()
