"""Exercise the real workflow shell with local stand-ins for remote commands."""

import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import yaml


WORKFLOWS = Path(__file__).with_name("workflows")


class ReleaseSummaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflow, = sorted(WORKFLOWS.glob("*static-checks.yml"))
        data = yaml.load(workflow.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        cls.step = next(step for step in data["jobs"]["deploy-databricks"]["steps"]
                        if step.get("name") == "Validate, plan and apply the bundle")
        cls.has_app = "DEPLOY_OPTIONAL_APP" in cls.step["env"]

    def check_run(self, operation, failure, expected, *, deploy_app=False, app_restart=False):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            summary = root / "summary"
            stubs = {
                "gh": 'printf "%s\\n" "$GITHUB_SHA"',
                "databricks": '''
                    if [[ "$1 $2" == "$FAILURE" ]]; then
                        printf '%s\\n' 'fixture-error-with-sensitive-detail' >&2
                        exit 12
                    fi
                    case "$1 $2" in
                        'bundle summary') printf '{"workspace":{"file_path":"/bundle"}}' ;;
                        'apps get') printf '{"compute_status":{"state":"%s"}}' "$APP_COMPUTE" ;;
                        'apps start') touch "$RUNNER_TEMP/app-started"; printf '{}' ;;
                        'apps list-deployments')
                            if [[ "$APP_COMPUTE" == STOPPED && ! -f "$RUNNER_TEMP/app-waited" ]]; then
                                [[ -f "$RUNNER_TEMP/app-started" ]] || exit 13
                                printf '[{"status":{"state":"IN_PROGRESS"}}]'
                            else
                                printf '[{"status":{"state":"SUCCEEDED"}}]'
                                touch "$RUNNER_TEMP/app-ready"
                            fi ;;
                        'apps deploy')
                            [[ -f "$RUNNER_TEMP/app-ready" ]] || exit 14
                            printf '{"deployment_id":"snapshot-id"}' ;;
                        *) printf '{}' ;;
                    esac
                ''',
                "sleep": 'touch "$RUNNER_TEMP/app-waited"',
                "python": '''
                    if [[ "$1" == "-c" ]]; then
                        exec "$REAL_PYTHON" "$@"
                    fi
                    if [[ -n "$FAILURE" && "$2" == "$FAILURE" ]]; then
                        printf '%s\\n' 'fixture-error-with-sensitive-detail' >&2
                        exit 12
                    fi
                ''',
            }
            for name, script in stubs.items():
                path = root / name
                path.write_text("#!/bin/bash\n" + script + "\n")
                path.chmod(0o700)
            result = subprocess.run(
                ["bash", "-eo", "pipefail", "-c", self.step["run"]],
                env={
                    "PATH": f"{root}:{os.environ['PATH']}",
                    "RUNNER_TEMP": str(root), "GITHUB_STEP_SUMMARY": str(summary),
                    "RELEASE_OPERATION": operation, "BUNDLE_TARGET": self.step["env"]["BUNDLE_TARGET"],
                    "GITHUB_REPOSITORY": "example/repo", "GITHUB_SHA": "a" * 40,
                    "GITHUB_RUN_ID": "1234", "GITHUB_RUN_ATTEMPT": "2",
                    "DEPLOY_OPTIONAL_APP": str(deploy_app).lower(),
                    "FAILURE": failure, "REAL_PYTHON": sys.executable,
                    "APP_COMPUTE": "STOPPED" if app_restart else "ACTIVE",
                },
                capture_output=True, text=True, timeout=15,
            )
            body = summary.read_text(encoding="utf-8")
            expected_exit = 0 if not failure else 12
            self.assertEqual(result.returncode, expected_exit, result.stderr)
            self.assertIn("Run `1234`, attempt `2`", body)
            self.assertIn("Commit `" + "a" * 40 + "`", body)
            self.assertNotIn("fixture-error-with-sensitive-detail", body)
            for line in expected:
                self.assertIn(line, body)

    def test_plan_and_status_do_not_claim_core_apply(self):
        self.check_run("plan", "", ["Saved plan validated: yes", "Core apply command completed: no"])
        self.check_run("status", "", ["Saved plan validated: no", "Core apply command completed: no"])

    def test_apply_failure_is_distinct_from_readback_failure(self):
        self.check_run("deploy", "bundle deploy",
                       ["Failed stage: Core apply", "Saved plan validated: yes", "Core apply command completed: no"])
        self.check_run("deploy", "smoke",
                       ["Failed stage: Core read-back", "Core apply command completed: yes", "Core read-back passed: no"])
        self.check_run("deploy", "", ["Core apply command completed: yes", "Core read-back passed: yes"])

        if self.has_app:
            self.check_optional_app_results()

    def check_optional_app_results(self):
        self.check_run("deploy", "apps deploy",
                       ["Failed stage: Optional App deploy", "Core read-back passed: yes", "Optional App verified: no"],
                       deploy_app=True)
        self.check_run("deploy", "",
                       ["Core read-back passed: yes", "Optional App verified: yes"], deploy_app=True)
        self.check_run("deploy", "",
                       ["Core read-back passed: yes", "Optional App verified: yes"],
                       deploy_app=True, app_restart=True)


if __name__ == "__main__":
    unittest.main()
