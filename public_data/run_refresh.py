"""Run the current and historical public refreshes independently."""

import subprocess
import sys
from pathlib import Path


def run(phase, fetch_outcome=None):
    if phase not in {"fetch", "publish"}:
        raise ValueError("Expected fetch or publish")
    if phase == "publish" and fetch_outcome not in {"success", "failure"}:
        raise ValueError("Missing protected fetch step outcome")
    failed = []
    for script in ("refresh.py", "publish_history.py"):
        path = Path(__file__).with_name(script)
        result = subprocess.run([sys.executable, "-B", str(path), phase], check=False)
        if result.returncode:
            failed.append(script)
    if failed:
        print(f"Public {phase} failed in {', '.join(failed)}", file=sys.stderr)
    return bool(failed) or (phase == "publish" and fetch_outcome == "failure")


if __name__ == "__main__":
    sys.exit(run(*sys.argv[1:]))
