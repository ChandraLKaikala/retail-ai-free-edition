"""Write allowlisted, commit-specific acceptance stages without saving secrets."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re

REPOSITORIES = {
    "ChandraLKaikala/retail-ai-free-edition": "free",
    "ChandraLKaikala/Careflow360": "ci",
    "ChandraLKaikala/JohnSnowDatabricks": "dev",
}
STAGES = ("source_validation", "workspace_authentication", "plan", "core_deployment", "core_readback",
          "optional_app", "workload_execution", "model_acceptance")
STATUSES = {"not_run", "passed", "failed", "skipped"}


def new_record(repository, commit_sha, target, operation, *, run_id=None, attempt=None):
    if REPOSITORIES.get(repository) != target or not re.fullmatch(r"[0-9a-f]{40}", commit_sha):
        raise ValueError("Evidence requires a known repository/target and full commit SHA")
    if operation not in {"status", "plan", "deploy", "app", "local_validation"}:
        raise ValueError("Invalid evidence operation")
    for value in (run_id, attempt):
        if value is not None and not re.fullmatch(r"[1-9][0-9]*", str(value)):
            raise ValueError("Invalid workflow execution identity")
    return {"schema_version": 1, "repository": repository, "commit_sha": commit_sha,
            "target": target, "operation": operation,
            "github_run_id": str(run_id) if run_id is not None else None,
            "github_run_attempt": str(attempt) if attempt is not None else None,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "stages": {stage: {"status": "not_run"} for stage in STAGES},
            "input_sha256": {}}


def record_stage(record, stage, status):
    if stage not in STAGES or status not in STATUSES:
        raise ValueError("Unknown evidence stage or status")
    # A plan, local check, or deployed definition cannot certify workload/model execution.
    if stage in {"workload_execution", "model_acceptance"} and status == "passed":
        raise ValueError("Runtime acceptance requires its separate run-specific evidence validator")
    if record["operation"] in {"status", "plan", "local_validation"} and stage in {
        "core_deployment", "core_readback", "optional_app"
    } and status == "passed":
        raise ValueError("Read-only evidence cannot certify deployment")
    previous = record["stages"][stage]["status"]
    if previous != "not_run" and previous != status:
        raise ValueError("A terminal stage cannot be rewritten; use a new run attempt")
    record["stages"][stage] = {"status": status, "observed_at": datetime.now(timezone.utc).isoformat()}
    return record


def add_digest(record, name, path):
    if name not in {"configuration", "plan", "summary"}:
        raise ValueError("Only reviewed release input hashes may be recorded")
    raw = Path(path).read_bytes()
    if len(raw) > 16 * 1024 * 1024:
        raise ValueError("Release input is too large")
    record["input_sha256"][name] = hashlib.sha256(raw).hexdigest()


def save_record(record, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path")
    parser.add_argument("--repository", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--operation", required=True)
    parser.add_argument("--stage", choices=STAGES)
    parser.add_argument("--status", choices=sorted(STATUSES))
    parser.add_argument("--summary", action="store_true")
    args = parser.parse_args()
    fresh = new_record(args.repository, args.commit, args.target, args.operation,
                       run_id=os.environ.get("GITHUB_RUN_ID"), attempt=os.environ.get("GITHUB_RUN_ATTEMPT"))
    path = Path(args.path)
    record = json.loads(path.read_text()) if path.exists() else fresh
    for field in ("schema_version", "repository", "commit_sha", "target", "operation", "github_run_id", "github_run_attempt"):
        if record.get(field) != fresh[field]:
            raise ValueError("Cannot reuse evidence for another commit, target, operation, or run attempt")
    if bool(args.stage) != bool(args.status):
        raise ValueError("Stage and status must be supplied together")
    if args.stage:
        record_stage(record, args.stage, args.status)
    save_record(record, path)
    if args.summary:
        print("### Release acceptance stages\n")
        print(f"Source `{record['repository']}@{record['commit_sha']}`; target `{record['target']}`.\n")
        print("| Stage | Result |\n| --- | --- |")
        for stage in STAGES:
            print(f"| {stage} | {record['stages'][stage]['status']} |")


if __name__ == "__main__":
    main()
