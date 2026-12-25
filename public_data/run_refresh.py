"""Publish only inputs whose protected fetch steps completed successfully."""

import subprocess
import sys
from pathlib import Path


def run(phase, snapshot_outcome, history_outcome):
    if phase != "publish" or any(
        outcome not in {"success", "failure"} for outcome in (snapshot_outcome, history_outcome)
    ):
        raise ValueError("Expected publish with both protected fetch step outcomes")

    failed = []
    for script, outcome in (("refresh.py", snapshot_outcome), ("publish_history.py", history_outcome)):
        if outcome == "failure":
            failed.append(f"{script} fetch")
            continue
        path = Path(__file__).with_name(script)
        try:
            result = subprocess.run([sys.executable, "-B", str(path), phase], check=False)
        except OSError:
            failed.append(f"{script} launch")
            continue
        if result.returncode:
            failed.append(f"{script} publish")
    if failed:
        print(f"Public refresh failed in {', '.join(failed)}", file=sys.stderr)
    return bool(failed)


if __name__ == "__main__":
    sys.exit(run(*sys.argv[1:]))
