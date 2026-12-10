"""Execute one reviewed repository release inside the portfolio workflow mutex.

No job or pipeline execution is triggered. Public source reads and Databricks
commands receive separate credential environments; command failures are redacted.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from release_evidence import new_record, record_stage, add_digest, save_record

COORDINATOR = "ChandraLKaikala/retail-ai-free-edition"
WORKFLOW = ".github/workflows/portfolio-release.yml"
PROJECTS = {
    "retail": {"repository": COORDINATOR, "target": "free", "workflow": "static-checks.yml", "job": "validate"},
    "careflow": {"repository": "ChandraLKaikala/Careflow360", "target": "ci",
                 "workflow": "careflow360-static-checks.yml", "job": "static-validation"},
    "johnsnow": {"repository": "ChandraLKaikala/JohnSnowDatabricks", "target": "dev",
                  "workflow": "static-checks.yml", "job": "validate"},
}


def request(project, sha):
    if project not in PROJECTS or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("Select a known project and its full lowercase 40-character main commit")
    return PROJECTS[project]


def check_context(*, mutating=False):
    if (os.environ.get("GITHUB_REPOSITORY") != COORDINATOR
            or os.environ.get("GITHUB_REF") != "refs/heads/main"
            or os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
            or os.environ.get("GITHUB_WORKFLOW_REF") != f"{COORDINATOR}/{WORKFLOW}@refs/heads/main"):
        raise ValueError("Releases must run through the main-branch portfolio coordinator")
    if mutating and (os.environ.get("PORTFOLIO_DEPLOY_ENABLED") != "true"
                     or os.environ.get("DATABRICKS_DEPLOY_LOCKED") == "true"):
        raise ValueError("Portfolio deployment is disabled or locked")


def environment(domain, project=None, sha=None):
    env = os.environ.copy()
    if domain != "github":
        env.pop("GH_TOKEN", None)
        env.pop("GITHUB_TOKEN", None)
    if domain != "databricks":
        for name in list(env):
            if name.startswith("DATABRICKS_"):
                env.pop(name)
    if project == "careflow":
        env["BUNDLE_VAR_model_code_revision"] = sha
    elif project == "retail":
        env["BUNDLE_VAR_deployment_commit"] = sha
    return env


def command(args, *, cwd=None, domain="local", project=None, sha=None, timeout=60):
    try:
        result = subprocess.run(args, cwd=cwd, env=environment(domain, project, sha),
                                text=True, capture_output=True, check=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        raise RuntimeError(f"Reviewed {domain} command failed; no credentials or raw response were logged") from None
    if len(result.stdout) > 16 * 1024 * 1024:
        raise ValueError("Release response exceeded its size limit")
    return result.stdout


def strict_json(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key in release response")
            result[key] = value
        return result
    def reject_constant(_):
        raise ValueError("Nonfinite JSON value in release response")
    result = json.loads(raw, object_pairs_hook=unique, parse_constant=reject_constant)
    if not isinstance(result, dict):
        raise ValueError("Release response must be an object")
    return result


def github(path):
    return strict_json(command(["gh", "api", path], domain="github", timeout=30))


def current_main(repository):
    value = github(f"repos/{repository}/git/ref/heads/main")["object"]["sha"]
    if not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError("Invalid main identity")
    return value


def verify_current_source(project, sha):
    source = request(project, sha)
    if current_main(source["repository"]) != sha:
        raise ValueError("Requested source commit has been superseded")
    coordinator_sha = os.environ.get("GITHUB_SHA", "")
    if not re.fullmatch(r"[0-9a-f]{40}", coordinator_sha) or current_main(COORDINATOR) != coordinator_sha:
        raise ValueError("Coordinator commit has been superseded")


def accepted_validation(source, sha, runs, jobs_for_run):
    candidates = [run for run in runs if isinstance(run, dict)
                  and run.get("head_sha") == sha and run.get("event") == "push"
                  and run.get("head_branch") == "main"
                  and run.get("path") == f".github/workflows/{source['workflow']}"
                  and run.get("head_repository", {}).get("full_name") == source["repository"]]
    if not candidates or any(type(run.get("id")) is not int or run["id"] <= 0 for run in candidates):
        raise ValueError("No identifiable source validation run for this main commit")
    latest = max(candidates, key=lambda run: run["id"])
    if latest.get("status") != "completed" or latest.get("conclusion") != "success":
        raise ValueError("Latest source validation run has not succeeded")
    attempt = latest.get("run_attempt")
    if type(attempt) is not int or attempt <= 0:
        raise ValueError("Source validation lacks its exact run attempt")
    matches = [job for job in jobs_for_run(latest["id"], attempt) if job.get("name") == source["job"]]
    if len(matches) != 1 or matches[0].get("conclusion") != "success" or matches[0].get("status") != "completed":
        raise ValueError("The required validation job did not succeed")
    return {"run_id": latest["id"], "run_attempt": attempt, "head_sha": sha, "workflow": source["workflow"]}


def validation_run(project, sha):
    source = request(project, sha)
    response = github(f"repos/{source['repository']}/actions/workflows/{source['workflow']}/runs?head_sha={sha}&event=push&branch=main&per_page=20")
    runs = response.get("workflow_runs")
    if not isinstance(runs, list) or len(runs) > 20:
        raise ValueError("Invalid bounded source validation response")

    def jobs(run_id, attempt):
        response = github(f"repos/{source['repository']}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100")
        values = response.get("jobs")
        if not isinstance(values, list) or response.get("total_count") != len(values):
            raise ValueError("Incomplete validation job evidence")
        return values
    return accepted_validation(source, sha, runs, jobs)


def verify_validations(project, sha):
    source = validation_run(project, sha)
    coordinator_sha = os.environ["GITHUB_SHA"]
    coordinator = source if project == "retail" and sha == coordinator_sha else validation_run("retail", coordinator_sha)
    return {"source_validation_run": source, "coordinator_validation_run": coordinator}


def verify_checkout(path, project, sha):
    source = request(project, sha)
    if command(["git", "rev-parse", "HEAD"], cwd=path).strip() != sha:
        raise ValueError("Checked-out source does not match the requested commit")
    command(["git", "diff", "--exit-code", "HEAD"], cwd=path)
    marker = strict_json((path / ".github/portfolio-target.json").read_text())
    expected = {"schema_version": 1, "coordinator_repository": COORDINATOR,
                "coordinator_workflow": WORKFLOW, "project": project,
                "target": source["target"], "direct_deployment": False}
    if marker != expected:
        raise ValueError("Source has not adopted the reviewed coordinator contract")


def prepare(path, project, sha):
    check_context()
    verify_current_source(project, sha)
    validations = verify_validations(project, sha)
    source = request(project, sha)
    if path.exists():
        raise ValueError("Source checkout must use a fresh directory")
    path.mkdir(parents=True)
    command(["git", "init", "--quiet"], cwd=path)
    command(["git", "fetch", "--depth=1", f"https://github.com/{source['repository']}.git", sha], cwd=path, timeout=120)
    command(["git", "checkout", "--quiet", "--detach", "FETCH_HEAD"], cwd=path)
    verify_checkout(path, project, sha)
    return validations


def app_path(summary):
    value = summary.get("workspace", {}).get("file_path")
    if (not isinstance(value, str) or not value.startswith("/Workspace/")
            or len(value) > 2048 or any(character in value for character in "\r\n\x00")):
        raise ValueError("Bundle did not return a safe workspace source path")
    return value + "/extensions/app"


def output(name, value):
    if "GITHUB_OUTPUT" in os.environ:
        if not isinstance(value, str) or any(character in value for character in "\r\n"):
            raise ValueError("Invalid workflow output")
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as stream:
            stream.write(f"{name}={value}\n")


def execute(path, project, sha, operation, evidence_path, *, expected_app_source=None):
    source = request(project, sha)
    record = new_record(source["repository"], sha, source["target"], operation,
                        run_id=os.environ.get("GITHUB_RUN_ID"), attempt=os.environ.get("GITHUB_RUN_ATTEMPT"))
    record["coordinator_commit_sha"] = os.environ.get("GITHUB_SHA")
    stage = "source_validation"
    try:
        check_context(mutating=operation in {"deploy", "app"})
        verify_checkout(path, project, sha)
        verify_current_source(project, sha)
        record.update(verify_validations(project, sha))
        record_stage(record, stage, "passed")

        def db(*args, timeout=180):
            return command(["databricks", *args], cwd=path, domain="databricks",
                           project=project, sha=sha, timeout=timeout)

        def check(*args, credentials=True):
            return command([sys.executable, ".github/databricks_release_check.py", *map(str, args)],
                           cwd=path, domain="databricks" if credentials else "local",
                           project=project, sha=sha, timeout=180)

        stage = "workspace_authentication"
        check("auth")
        record_stage(record, stage, "passed")
        stage = "optional_app" if operation == "app" else "plan"
        with tempfile.TemporaryDirectory(prefix="portfolio-plan-") as temporary:
            temporary = Path(temporary)
            config, plan, summary = [temporary / name for name in ("config.json", "plan.json", "summary.json")]
            if operation == "app":
                if project != "retail" or not expected_app_source:
                    raise ValueError("Optional App needs a successful Retail core release")
                summary.write_text(db("bundle", "summary", "-t", source["target"], "-o", "json"))
                source_path = app_path(strict_json(summary.read_text()))
                if source_path != expected_app_source:
                    raise ValueError("App source differs from the successful core deployment")
                verify_current_source(project, sha)
                state = strict_json(db("apps", "get", "retail-ai-platform", "-o", "json"))
                if state.get("name") != "retail-ai-platform":
                    raise ValueError("Unexpected optional App identity")
                if state.get("compute_status", {}).get("state") != "ACTIVE":
                    db("apps", "start", "retail-ai-platform", "--timeout", "5m", timeout=330)
                verify_current_source(project, sha)
                deployment = strict_json(db("apps", "deploy", "retail-ai-platform", "--mode", "SNAPSHOT",
                    "--source-code-path", source_path, "--timeout", "5m", "-o", "json", timeout=330))
                deployment_id = deployment.get("deployment_id")
                if not isinstance(deployment_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", deployment_id):
                    raise ValueError("App deployment did not return a valid identity")
                check("app", summary, deployment_id)
                record["app_deployment_id"] = deployment_id
                record_stage(record, stage, "passed")
                add_digest(record, "summary", summary)
                return
            config.write_text(db("bundle", "validate", "-t", source["target"], "-o", "json"))
            plan.write_text(db("bundle", "plan", "-t", source["target"], "-o", "json"))
            check("plan", config, plan, credentials=False)
            add_digest(record, "configuration", config)
            add_digest(record, "plan", plan)
            record_stage(record, stage, "passed")
            if operation == "plan":
                record_stage(record, "core_deployment", "skipped")
                record_stage(record, "optional_app", "skipped")
                return
            stage = "core_deployment"
            verify_current_source(project, sha)
            db("bundle", "deploy", "-t", source["target"], "--plan", str(plan), timeout=600)
            record_stage(record, stage, "passed")
            stage = "core_readback"
            summary.write_text(db("bundle", "summary", "-t", source["target"], "-o", "json"))
            check("smoke", summary, config)
            add_digest(record, "summary", summary)
            record_stage(record, stage, "passed")
            if project == "retail":
                output("app_source", app_path(strict_json(summary.read_text())))
            if os.environ.get("DEPLOY_OPTIONAL_APP") != "true":
                record_stage(record, "optional_app", "skipped")
            output("core_ready", "true")
    except (ValueError, RuntimeError, OSError, KeyError, TypeError):
        if record["stages"][stage]["status"] == "not_run":
            record_stage(record, stage, "failed")
        raise
    finally:
        save_record(record, evidence_path)
        summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_path:
            with Path(summary_path).open("a") as stream:
                stream.write(f"## {project} {operation}\n\nCommit `{sha}`; target `{source['target']}`.\n\n")
                stream.write("| Stage | Result |\n| --- | --- |\n")
                for name, result in record["stages"].items():
                    stream.write(f"| {name} | {result['status']} |\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["prepare", "core", "app"])
    parser.add_argument("--project", required=True, choices=PROJECTS)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--source-dir", required=True, type=Path)
    parser.add_argument("--operation", choices=["plan", "deploy"], default="plan")
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--expected-app-source")
    args = parser.parse_args()
    try:
        if args.phase == "prepare":
            source = request(args.project, args.sha)
            record = new_record(source["repository"], args.sha, source["target"], "plan",
                                run_id=os.environ.get("GITHUB_RUN_ID"), attempt=os.environ.get("GITHUB_RUN_ATTEMPT"))
            try:
                record.update(prepare(args.source_dir, args.project, args.sha))
                record_stage(record, "source_validation", "passed")
            except (ValueError, RuntimeError, OSError, KeyError, TypeError):
                record_stage(record, "source_validation", "failed")
                raise
            finally:
                if args.evidence:
                    save_record(record, args.evidence)
        else:
            if args.evidence is None:
                raise ValueError("Release execution requires an evidence output")
            execute(args.source_dir, args.project, args.sha, "app" if args.phase == "app" else args.operation,
                    args.evidence, expected_app_source=args.expected_app_source)
    except (ValueError, RuntimeError, OSError, KeyError, TypeError):
        sys.exit("Portfolio release failed its source, validation, or execution checks; inspect the stage evidence.")


if __name__ == "__main__":
    main()
