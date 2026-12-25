"""Keep untrusted CI separate from credentials for the adopted bundle."""
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import subprocess
import re
import unittest

import yaml


REVIEWED_ACTIONS = {"actions/checkout", "actions/setup-python", "actions/setup-java"}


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
                !cancelled() &&
                github.ref == 'refs/heads/main' &&
                ((github.event_name == 'workflow_dispatch' && inputs.operation == 'status') ||
                 (needs.{validation_job}.result == 'success' &&
                  vars.DATABRICKS_DEPLOY_LOCKED != 'true' &&
                  (github.event_name == 'workflow_dispatch' ||
                   (github.event_name == 'push' && vars.DATABRICKS_DEPLOY_ENABLED == 'true'))))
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


PUBLIC_WORKFLOW = "public-source-ingestion.yml"
PUBLIC_REPOSITORY = "ChandraLKaikala/retail-ai-free-edition"
PUBLIC_CRON = "17 9 * * *"
VALIDATION_WORKFLOW = "static-checks.yml"
VALIDATION_JOB = "validate"


def check_public_source_workflow(workflow):
    if set(workflow) != {"name", "on", "permissions", "jobs"}:
        raise ValueError("Public refresh workflow must declare only its triggers, permissions and job")
    if workflow["on"] != {"schedule": [{"cron": PUBLIC_CRON}], "workflow_dispatch": ""}:
        raise ValueError("Public refresh must only run on its approved schedule or manual dispatch")
    if workflow["permissions"] != {"actions": "read", "contents": "read"}:
        raise ValueError("Public refresh must request read-only permissions")

    if set(workflow["jobs"]) != {"refresh"}:
        raise ValueError("Public refresh must have exactly one protected refresh job")
    job = workflow["jobs"]["refresh"]
    condition = f"""
        github.repository == '{PUBLIC_REPOSITORY}' &&
        github.ref == 'refs/heads/main' &&
        (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') &&
        vars.DATABRICKS_DEPLOY_LOCKED != 'true'
    """
    if job.get("if", "").split() != condition.split():
        raise ValueError("Public refresh must enforce the approved repository, main, event and lock")
    settings = {
        "environment": "databricks-free",
        "concurrency": {"group": "databricks-public-source-ingestion", "cancel-in-progress": "false"},
        "runs-on": "ubuntu-24.04",
        "timeout-minutes": "35",
    }
    if {key: value for key, value in job.items() if key not in {"if", "steps"}} != settings:
        raise ValueError("Public refresh must use the protected environment and a serialized, bounded runner")

    steps = job.get("steps", [])
    if len(steps) != 5:
        raise ValueError("Public refresh requires checkout, fetch, validation and publication in order")
    checkout, snapshot, history, validation, publish = ({key: value for key, value in step.items() if key != "name"}
                                            for step in steps)
    if checkout != {
        "uses": "actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803",
        "with": {"persist-credentials": "false", "ref": "${{ github.sha }}"},
    }:
        raise ValueError("Public refresh must check out the triggering commit without persisting credentials")
    if snapshot != {
        "id": "fetch_snapshot", "continue-on-error": "true",
        "run": "python3 -B public_data/refresh.py fetch",
    }:
        raise ValueError("Public snapshot must stage without credentials")
    history_commands = [
        'python3 -m venv "$RUNNER_TEMP/public-history-venv"',
        '"$RUNNER_TEMP/public-history-venv/bin/python" -m pip --isolated --disable-pip-version-check install \\',
        '  --require-hashes --only-binary=:all: --no-deps --timeout=15 --retries=2 \\',
        '  --index-url=https://pypi.org/simple -r public_data/history-requirements.txt',
        '"$RUNNER_TEMP/public-history-venv/bin/python" -B public_data/publish_history.py fetch',
    ]
    if history != {"shell": "bash", "id": "fetch_history", "continue-on-error": "true",
                   "run": "\n".join(history_commands) + "\n"}:
        raise ValueError("Public fetch must install the pinned wheel and stage history without credentials")
    if (set(validation) != {"shell", "env", "run"}
            or validation["shell"] != "bash"
            or validation["env"] != {"GH_TOKEN": "${{ github.token }}"}
            or references_secrets(validation)):
        raise ValueError("Public refresh validation must only have access to the read-only GitHub token")
    if publish != {
        "shell": "bash",
        "run": (
            'python3 -B public_data/run_refresh.py '
            'publish "${{ steps.fetch_snapshot.outcome }}" "${{ steps.fetch_history.outcome }}"\n'
        ),
        "env": {
            "FETCH_SNAPSHOT_SHA256": "${{ steps.fetch_snapshot.outputs.receipt_sha256 }}",
            "FETCH_HISTORY_SHA256": "${{ steps.fetch_history.outputs.receipt_sha256 }}",
            "DATABRICKS_HOST": "${{ secrets.DATABRICKS_HOST }}",
            "DATABRICKS_TOKEN": "${{ secrets.DATABRICKS_TOKEN }}",
        },
    }:
        raise ValueError("Public publication must scope the two environment secrets to the first-party publisher")


class WorkflowAccessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflows = Path(__file__).resolve().parent / "workflows"
        paths = sorted([*workflows.glob("*.yml"), *workflows.glob("*.yaml")])
        if {path.name for path in paths} != {VALIDATION_WORKFLOW, PUBLIC_WORKFLOW}:
            raise ValueError("Review newly added workflows before allowing them in CI")
        cls.workflow = yaml.load((workflows / VALIDATION_WORKFLOW).read_text(encoding="utf-8"),
                                 Loader=yaml.BaseLoader)

        cls.public_workflow = yaml.load((workflows / PUBLIC_WORKFLOW).read_text(encoding="utf-8"),
                                        Loader=yaml.BaseLoader)

    def test_tracked_workflow(self):
        check_workflow(self.workflow)

    def test_public_source_workflow(self):
        check_public_source_workflow(self.public_workflow)

    def test_rejects_unsafe_public_refresh_changes(self):
        for path, value, message in (
            (("on", "push"), {"branches": ["main"]}, "schedule or manual dispatch"),
            (("permissions", "contents"), "write", "read-only"),
            (("jobs", "refresh", "if"), "github.ref == 'refs/heads/main'", "event and lock"),
            (("jobs", "refresh", "environment"), "other", "protected environment"),
            (("jobs", "refresh", "steps", 0, "with", "ref"), "other", "triggering commit"),
            (("jobs", "refresh", "steps", 1, "env"), {"TOKEN": "${{ secrets.DATABRICKS_TOKEN }}"},
             "without credentials"),
            (("jobs", "refresh", "steps", 2, "env"), {"TOKEN": "${{ secrets.DATABRICKS_TOKEN }}"},
             "without credentials"),
            (("jobs", "refresh", "steps", 4, "run"),
             'python3 -B public_data/run_refresh.py publish success success', "first-party publisher"),
            (("jobs", "refresh", "steps", 4, "env", "FETCH_HISTORY_SHA256"),
             "${{ steps.fetch_snapshot.outputs.receipt_sha256 }}", "first-party publisher"),
            (("jobs", "refresh", "steps", 4, "env", "FETCH_SNAPSHOT_SHA256"),
             "", "first-party publisher"),
            (("jobs", "refresh", "steps", 4, "if"), "always()", "first-party publisher"),
        ):
            with self.subTest(path=path):
                workflow = deepcopy(self.public_workflow)
                target = workflow
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                with self.assertRaisesRegex(ValueError, message):
                    check_public_source_workflow(workflow)

    def test_public_refresh_requires_successful_validation_on_current_main(self):
        gate = self.public_workflow["jobs"]["refresh"]["steps"][3]["run"]
        sha = "a" * 40
        other_sha = "b" * 40
        with TemporaryDirectory() as directory:
            sandbox = Path(directory)
            git = sandbox / "git"
            git.write_text('#!/bin/bash\n[[ "$*" == "rev-parse HEAD" ]] || exit 99\n'
                           'printf "%s\\n" "$CHECKOUT_SHA"\n')
            git.chmod(0o700)
            sleep = sandbox / "sleep"
            sleep.write_text('#!/bin/bash\n[[ "$*" == 15 ]] || exit 99\ntouch "$POLL_MARKER"\n')
            sleep.chmod(0o700)
            gh = sandbox / "gh"
            gh.write_text("""#!/bin/bash
set -euo pipefail
workflow="repos/$GITHUB_REPOSITORY/actions/workflows/$VALIDATION_WORKFLOW/runs"
job_attempt="repos/$GITHUB_REPOSITORY/actions/runs/123/attempts/4/jobs"
new_attempt="repos/$GITHUB_REPOSITORY/actions/runs/123/attempts/5/jobs"
head="repos/$GITHUB_REPOSITORY/git/ref/heads/main"
if [[ "$*" == "api --method GET $workflow -f branch=main -f event=push -f head_sha=$GITHUB_SHA -F per_page=1 --jq "* ]]; then
    if [[ "$MOCK_RUN_SHA" == absent ]]; then
        exit 0
    fi
    if [[ "$MOCK_RUN_SHA" == appearing && ! -e "$POLL_MARKER" ]]; then
        exit 0
    fi
    if [[ "$MOCK_RUN_SHA" == appearing ]]; then
        MOCK_RUN_SHA="$GITHUB_SHA"
    fi
    if [[ "$MOCK_CONCLUSION" == "superseded" && -e "$JOB_READ_MARKER" ]]; then
        printf '123\\t5\\t%s\\tin_progress\\n' "$MOCK_RUN_SHA"
        exit 0
    fi
    if [[ "$MOCK_CONCLUSION" == "missing_job" ]]; then
        printf '123\\t4\\t%s\\tin_progress\\n' "$MOCK_RUN_SHA"
    else
        printf '123\\t4\\t%s\\tcompleted\\n' "$MOCK_RUN_SHA"
    fi
elif [[ "$*" == "api --paginate $job_attempt --jq "* && "$*" == *".name == \\"$VALIDATION_JOB\\""* ]]; then
    if [[ "$MOCK_CONCLUSION" == "superseded" ]]; then
        touch "$JOB_READ_MARKER"
        printf 'completed\\tsuccess\\n'
        exit 0
    fi
    if [[ "$MOCK_CONCLUSION" == "eventual" && -e "$POLL_MARKER" ]]; then
        printf 'completed\\tsuccess\\n'
    elif [[ "$MOCK_CONCLUSION" == "missing_job" || "$MOCK_CONCLUSION" == "completed_without_job" ]]; then
        exit 0
    elif [[ "$MOCK_CONCLUSION" == "eventual" || "$MOCK_CONCLUSION" == "pending" ]]; then
        printf 'in_progress\\t\\n'
    else
        printf '%s\\n' "$MOCK_CONCLUSION"
    fi
elif [[ "$*" == "api --paginate $new_attempt --jq "* && "$MOCK_CONCLUSION" == "superseded" ]]; then
    exit 0
elif [[ "$*" == "api $head --jq .object.sha" ]]; then
    printf '%s\\n' "$MOCK_MAIN_SHA"
else
    exit 99
fi
""")
            gh.chmod(0o700)
            for checkout_sha, run_sha, conclusion, main_sha, expected in (
                (sha, sha, "completed\tsuccess", sha, ""),
                (sha, sha, "eventual", sha, ""),
                (sha, sha, "superseded", sha, "latest attempt"),
                (sha, "appearing", "completed\tsuccess", sha, ""),
                (sha, sha, "pending", sha, "latest attempt"),
                (sha, sha, "missing_job", sha, "latest attempt"),
                (sha, sha, "completed_without_job", sha, "latest attempt"),
                (other_sha, sha, "completed\tsuccess", sha, "checkout does not match"),
                (sha, "absent", "completed\tsuccess", sha, "No push validation run"),
                (sha, other_sha, "completed\tsuccess", sha, "No push validation run"),
                (sha, sha, "", sha, "latest attempt"),
                (sha, sha, "completed\tfailure", sha, "latest attempt"),
                (sha, sha, "completed\tsuccess\ncompleted\tsuccess", sha, "latest attempt"),
                (sha, sha, "completed\tsuccess", other_sha, "Main advanced"),
            ):
                with self.subTest(checkout=checkout_sha, run=run_sha, conclusion=conclusion, main=main_sha):
                    marker = sandbox / "poll_started"
                    marker.unlink(missing_ok=True)
                    job_marker = sandbox / "job_read"
                    job_marker.unlink(missing_ok=True)
                    outcome = subprocess.run(
                        ["bash", "-eo", "pipefail", "-c", gate],
                        env={**os.environ, "PATH": f"{sandbox}:{os.environ['PATH']}",
                             "GITHUB_REPOSITORY": PUBLIC_REPOSITORY, "GITHUB_SHA": sha,
                             "VALIDATION_WORKFLOW": VALIDATION_WORKFLOW, "VALIDATION_JOB": VALIDATION_JOB,
                             "CHECKOUT_SHA": checkout_sha, "MOCK_RUN_SHA": run_sha,
                             "MOCK_CONCLUSION": conclusion, "MOCK_MAIN_SHA": main_sha,
                             "POLL_MARKER": str(marker), "JOB_READ_MARKER": str(job_marker)},
                        capture_output=True, text=True, timeout=10,
                    )
                    self.assertEqual(outcome.returncode, int(bool(expected)), outcome.stderr)
                    if conclusion in {"eventual", "pending", "missing_job"} or run_sha == "appearing":
                        self.assertTrue(marker.exists())
                    if conclusion == "completed_without_job":
                        self.assertFalse(marker.exists())
                    if expected:
                        self.assertIn(expected, outcome.stdout)

    def test_rejects_untrusted_trigger(self):
        workflow = deepcopy(self.workflow)
        workflow["on"]["pull_request_target"] = {"branches": ["main"]}
        with self.assertRaisesRegex(ValueError, "events"):
            check_workflow(workflow)

    def test_rejects_lock_bypass(self):
        workflow = deepcopy(self.workflow)
        release = workflow["jobs"]["deploy-databricks"]
        release["if"] = release["if"].replace("vars.DATABRICKS_DEPLOY_LOCKED != 'true' &&", "")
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
