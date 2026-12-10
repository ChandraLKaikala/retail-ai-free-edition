"""Validate exported multi-day run evidence; never manufactures live acceptance."""

import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re


def load_evidence(path):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate evidence key")
            result[key] = value
        return result
    with Path(path).open("rb") as stream:
        raw = stream.read(1_000_001)
    if len(raw) > 1_000_000:
        raise ValueError("Acceptance evidence exceeds one megabyte")
    return json.loads(raw,object_pairs_hook=unique_pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("Nonfinite evidence")))


def _identity(value, pattern, name):
    if not isinstance(value, str) or re.fullmatch(pattern, value) is None:
        raise ValueError(f"Invalid {name}")
    return value


def _inventory(value):
    if not isinstance(value, dict) or set(value) != {"churn_model", "segmentation_model"}:
        raise ValueError("Both model inventories are required")
    result = {}
    for name, versions in value.items():
        if not isinstance(versions,list) or not 0 <= len(versions) <= 10000:
            raise ValueError("Invalid model inventory bounds")
        for version in versions:
            _identity(version,r"[1-9][0-9]*","registry version")
        if len(set(versions)) != len(versions):
            raise ValueError("Duplicate registry version")
        result[name] = set(versions)
    return result


def validate_evidence(evidence, source_commit, *, now=None):
    _identity(source_commit,r"[0-9a-f]{40}","expected source commit")
    if (not isinstance(evidence,dict) or type(evidence.get("schema_version")) is not int or evidence["schema_version"] != 1
            or evidence.get("repository") != "ChandraLKaikala/retail-ai-free-edition"
            or evidence.get("source_commit") != source_commit):
        raise ValueError("Evidence must name this repository and the exact reviewed commit")
    runs = evidence.get("runs")
    if not isinstance(runs,list) or not 3 <= len(runs) <= 14:
        raise ValueError("Require 3..14 run receipts, one on each consecutive UTC day")
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("Acceptance clock must have a timezone")
    identities, days, cutoffs = set(), [], []
    baseline, baseline_inventory, release_week = None, None, None
    for index, run in enumerate(runs):
        if not isinstance(run,dict) or run.get("source_commit") != source_commit:
            raise ValueError("Every run must prove the same exact source commit")
        run_id = _identity(run.get("run_id"),r"[1-9][0-9]*","job run ID")
        scoring_id = _identity(run.get("scoring_run_id"),r"[0-9a-f]{32}","scoring run ID")
        if run_id in identities or scoring_id in identities:
            raise ValueError("Run evidence was reused")
        identities.update((run_id,scoring_id))
        if not isinstance(run.get("finished_at"),str):
            raise ValueError("Run completion timestamp is required")
        finished = datetime.fromisoformat(run["finished_at"].replace("Z","+00:00"))
        if finished.tzinfo is None or finished.utcoffset() != timedelta(0) or finished > now:
            raise ValueError("Run completion must be a past UTC timestamp")
        if run.get("status") != "SUCCEEDED" or run.get("runtime_checks_passed") is not True:
            raise ValueError("Every run requires successful runtime checks")
        if "fallback_reason" not in run or run["fallback_reason"] is not None:
            raise ValueError("Fallback is not acceptance of the candidate release")
        cutoff = date.fromisoformat(run["feature_cutoff"])
        if cutoff > finished.date():
            raise ValueError("Feature cutoff is in the future")
        days.append(finished.date())
        cutoffs.append(cutoff)
        week = date.fromisoformat(run["release_week"])
        if week.weekday() != 0 or not week <= finished.date() <= week + timedelta(days=6):
            raise ValueError("Receipts must observe reuse within the stated UTC release week")
        release_week = release_week or week
        if week != release_week:
            raise ValueError("The observation window crosses release weeks")
        count = run.get("scored_customers")
        if type(count) is not int or count < 1 or type(run.get("distinct_customers")) is not int or run["distinct_customers"] != count:
            raise ValueError("Prediction coverage must be positive and unique")
        if (type(run.get("expected_customers")) is not int or run["expected_customers"] != count
                or type(run.get("invalid_predictions")) is not int or run["invalid_predictions"] != 0):
            raise ValueError("Predictions must cover the eligible population with no invalid values")
        models = run.get("models")
        if not isinstance(models,dict) or set(models) != {"churn_model","segmentation_model","anomaly_run_id"}:
            raise ValueError("Complete model provenance is required")
        for name in ("churn_model","segmentation_model"):
            model = models[name]
            if not isinstance(model,dict) or model.get("status") != "READY":
                raise ValueError("Registered model must read back READY")
            _identity(model.get("version"),r"[1-9][0-9]*","model version")
            _identity(model.get("run_id"),r"[0-9a-f]{32}","training run ID")
            _identity(model.get("sha256"),r"[0-9a-f]{64}","artifact digest")
        if models["anomaly_run_id"] != models["churn_model"]["run_id"]:
            raise ValueError("Anomaly and churn artifacts must have matching provenance")
        if models["segmentation_model"]["run_id"] != models["churn_model"]["run_id"]:
            raise ValueError("Registered model set must share the approved training run")
        before = _inventory(run.get("registry_before"))
        after = _inventory(run.get("registry_after"))
        if any(not before[name].issubset(after[name]) for name in before):
            raise ValueError("Registry versions disappeared during the observed run")
        if any(models[name]["version"] not in after[name] for name in after):
            raise ValueError("Serving model missing from registry readback")
        if index == 0:
            baseline,baseline_inventory = models,after
        elif (models != baseline or run.get("mode") != "inference"
              or before != after or after != baseline_inventory):
            raise ValueError("Later days must reuse the exact model artifacts without registration changes")
        if run.get("mode") not in {"release","inference"}:
            raise ValueError("Unknown model execution mode")
        if run["mode"] == "inference" and before != after:
            raise ValueError("Inference changed the registry")
    if any(right != left + timedelta(days=1) for left,right in zip(days,days[1:])):
        raise ValueError("Actual completion dates must be consecutive distinct UTC days")
    if any(right <= left for left,right in zip(cutoffs,cutoffs[1:])):
        raise ValueError("Feature cutoffs must advance on subsequent days")
    return {"status":"RECORDED_EVIDENCE_VALIDATED","source_commit":source_commit,
            "observed_days":len(days),"first_day":str(days[0]),"last_day":str(days[-1]),
            "scope":"Offline validation of supplied run receipts; verify original Databricks runs and artifact exports."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence",type=Path)
    parser.add_argument("--source-commit",required=True)
    args = parser.parse_args()
    try:
        result = validate_evidence(load_evidence(args.evidence),args.source_commit)
    except (ValueError,TypeError,KeyError,OSError) as error:
        raise SystemExit(f"Model release acceptance failed: {error}") from error
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__ == "__main__":
    main()
