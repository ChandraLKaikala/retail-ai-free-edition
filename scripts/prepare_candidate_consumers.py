#!/usr/bin/env python3
"""Render isolated review files only; never publish an asset or change a reader."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "RetailAI_EndToEnd_Lakehouse"
MAX_METADATA_BYTES = 4_000_000
sys.path.insert(0, str(SOURCE))
from retail_candidate_consumers import render_consumer_artifacts


def read_json(path):
    if not path.is_file():
        raise ValueError("Consumer input must be a regular file")
    with path.open("rb") as stream:
        data = stream.read(MAX_METADATA_BYTES + 1)
    if len(data) > MAX_METADATA_BYTES:
        raise ValueError("Consumer input exceeds its bounded metadata budget")
    def unique(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("Duplicate JSON keys are not accepted")
            result[key] = value
        return result
    def reject_constant(_value):
        raise ValueError("Nonfinite JSON values are not accepted")

    def finite_float(raw):
        value = float(raw)
        if not math.isfinite(value):
            reject_constant(raw)
        return value

    return json.loads(data, object_pairs_hook=unique, parse_constant=reject_constant, parse_float=finite_float)


def prepare(money_path, stream_path, output):
    rendered = render_consumer_artifacts(
        read_json(ROOT / "dashboards/retail_gold_explorer.lvdash.json"),
        read_json(ROOT / "extensions/genie/retail_ai_space.json"),
        read_json(money_path), read_json(stream_path),
    )
    # Preserve existing evidence/artifacts. A fresh directory is required.
    output.mkdir(parents=True, exist_ok=False)
    assets = {"candidate_dashboard.lvdash.json": rendered["dashboard"],
              "candidate_genie_space.json": rendered["genie"],
              "candidate_bindings.json": rendered["bindings"]}
    for name, value in assets.items():
        (output / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    package = output / "app"
    package.mkdir()
    # Copy exact current source; no duplicated maintained implementation and no
    # installation. The deployment request/permissions are reviewed separately.
    modules = ("retail_candidate_consumers.py", "retail_candidate_release.py", "retail_candidate_materialization.py",
               "retail_money_migration.py", "retail_monetary_contract.py")
    for name in modules:
        shutil.copy2(SOURCE / name, package / name)
    for name in ("app.py", "app.yaml", "requirements.txt", "requirements.in"):
        shutil.copy2(ROOT / "extensions/app" / name, package / name)
    # Explicit binding is a proposed config file, never an edit to app.yaml or
    # a live environment. Unsetting it returns to the original reader path.
    (output / "proposed_app_environment.json").write_text(json.dumps({
        "RETAIL_MONEY_CANDIDATE_CATALOG": rendered["bindings"]["money"]["release"]["target_catalog"],
        "required_existing_bindings": ["RETAIL_CATALOG", "DATABRICKS_WAREHOUSE_ID"],
        "apply_status": "REQUIRES_SEPARATE_APPROVAL",
    }, indent=2) + "\n", encoding="utf-8")
    evidence = {"status": rendered["status"], "live_changes": False,
                "native_verification": "NOT_PERFORMED_BY_THIS_OFFLINE_RENDERER",
                "sha256": {str(path.relative_to(output)): hashlib.sha256(path.read_bytes()).hexdigest()
                           for path in sorted(output.rglob("*")) if path.is_file()}}
    (output / "render_evidence.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--money-resolution", type=Path, required=True)
    parser.add_argument("--stream-resolution", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = prepare(args.money_resolution, args.stream_resolution, args.output)
    print(json.dumps({"status": result["status"], "files": len(result["sha256"]), "live_changes": False}))


if __name__ == "__main__":
    main()
