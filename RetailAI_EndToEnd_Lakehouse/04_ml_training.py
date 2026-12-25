# Databricks notebook source
# MAGIC %md
# MAGIC # Retail model release and daily inference
# MAGIC The task reconciles each staged customer and its feature values against pinned inputs. It rechecks the staging and active Delta identities and versions before replacing scores. Same-cutoff retries preserve prior sampled customers and fill only remaining slots.
# MAGIC The synthetic churn target is no order placed in the following 30 days. Training, validation, gate and final cutoffs are 30 days apart. Daily release selection verifies monitoring metrics, segment labels and the training run date before scoring.

# MAGIC Validation prefers models that detect both classes above chance before comparing F1. Promotion still requires the separate untouched gate. Class probability columns must correspond to labels 0 and 1 in order.

# COMMAND ----------

import json
import hashlib
import time
import tempfile
import yaml
from pathlib import Path
import math
import os
import re
import uuid
from datetime import datetime, timedelta, timezone

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, balanced_accuracy_score, brier_score_loss, confusion_matrix, f1_score, precision_score, recall_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from mlflow.exceptions import MlflowException
from retail_candidate_release import table_pin
from retail_publication import read_publication
from retail_score_contract import decode_model_release, validate_scoring_metadata
from retail_demand_forecast import (
    FORECAST_HISTORY_DAYS, FORECAST_TARGET_DAYS, pinned_forecast_versions, publish_forecast, require_forecast_coverage,
)

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0])
CAT = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Invalid catalog")
dbutils.widgets.dropdown("run_mode", "production", ["production", "evaluate_only"])
run_mode = dbutils.widgets.get("run_mode")
if run_mode not in {"production", "evaluate_only"}:
    raise ValueError("Unknown Retail ML run mode. Use production or evaluate_only.")
evaluation_only = run_mode == "evaluate_only"
spark.conf.set("spark.sql.session.timeZone", "UTC")
os.environ["MLFLOW_USE_DATABRICKS_SDK_MODEL_ARTIFACTS_REPO_FOR_UC"] = "True"
mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
dbutils.widgets.text("mlflow_experiment", f"/Users/{user}/retail-ai-free-edition")
mlflow.set_experiment(dbutils.widgets.get("mlflow_experiment"))
registry = mlflow.MlflowClient(registry_uri="databricks-uc")
ML = f"{CAT}.retail_ml"
OPS = f"{CAT}.retail_monitoring"
FEAT = ["orders_90d", "active_days_90d", "recency_days", "orders_30d"]
CHURN_FEAT = FEAT + ["tenure_days"]
started = datetime.now(timezone.utc)
RUN_ID = uuid.uuid4().hex
sample_limit = 4000
TRAIN_CONFIG = {"seed":42,"forest_trees":75,"forest_depth":7,"sample_limit":sample_limit,
                "cutoffs_days":[120,90,60,30],"feature_version":"order-activity-tenure-v2",
                "transformation_version":"curated-coverage-v2","features":CHURN_FEAT,"split":"signed-hash-cohorts-v1",
                "selection":"two-class-then-f1-v1","gate_version":"prevalence-incumbent-v2","frequency_groups":3,
                "anomaly_contamination":.05}


def published_input():
    publication = read_publication(spark, f"{OPS}.curation_publication")
    if publication is None or publication.status != "PUBLISHED":
        raise RuntimeError("Feature inputs have no completed curation publication")
    return publication.published_version, publication.publication_id

curation_version,publication_id = published_input()
TRAIN_CONFIG["transformation_version"] = curation_version
source_versions = {}
source_pins = {}
for table in ("fact_orders", "dim_customers"):
    name = f"{CAT}.retail_silver.{table}"
    pin = table_pin(spark, name)
    source_pins[table] = pin
    source_versions[table] = pin["version"]
    spark.sql(f"CREATE OR REPLACE TEMP VIEW ml_input_{table} AS SELECT * FROM {name} VERSION AS OF {pin['version']}")
if any(table_pin(spark, pin["table"])["table_id"] != pin["table_id"] for pin in source_pins.values()):
    raise RuntimeError("Physical Retail feature input identity changed during pinning")
if published_input() != (curation_version,publication_id):
    raise RuntimeError("Curation publication changed while pinning feature inputs")
CONFIG_DIGEST = hashlib.sha256(json.dumps(TRAIN_CONFIG,sort_keys=True).encode()).hexdigest()

def features(cutoff, labelled=False):
    """Reconstruct order placement as known by the cutoff. Exclude later status/refund changes."""
    future_label = """
      , CAST(COUNT_IF(d > :cutoff AND d <= date_add(:cutoff,30)) = 0 AS INT) AS churn_label
    """ if labelled else ""
    return spark.sql(f"""
      WITH orders AS (
        SELECT customer_id, TRY_CAST(order_date AS DATE) AS d FROM ml_input_fact_orders
        WHERE order_date BETWEEN date_sub(:cutoff,89) AND date_add(:cutoff,:lookahead)
      ), customers AS (
        SELECT customer_id, MIN(TRY_CAST(registration_date AS DATE)) AS registered FROM ml_input_dim_customers
        WHERE TRY_CAST(registration_date AS DATE) <= :cutoff GROUP BY customer_id
      )
      SELECT c.customer_id, COUNT_IF(d <= :cutoff) AS orders_90d,
        COUNT(DISTINCT IF(d <= :cutoff,d,NULL)) AS active_days_90d,
        COALESCE(datediff(:cutoff, MAX(IF(d <= :cutoff,d,NULL))),90) AS recency_days,
        COUNT_IF(d BETWEEN date_sub(:cutoff,29) AND :cutoff) AS orders_30d,
        datediff(:cutoff,MIN(c.registered)) AS tenure_days {future_label}
      FROM customers c LEFT JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.customer_id
    """, args={"cutoff": cutoff, "lookahead": 30 if labelled else 0})

def sample(cutoff, split):
    customer_hash = F.xxhash64("customer_id")
    bucket = F.pmod(F.xxhash64("customer_id", F.lit("retail-holdout-v1")), F.lit(2))
    if split in ("train", "validation"):
        include = customer_hash < 0
    else:
        include = (customer_hash >= 0) & (bucket == {"gate":0, "final":1}[split])
    return (features(cutoff, labelled=True).where(include).orderBy(F.xxhash64("customer_id"), "customer_id")
            .limit(sample_limit).toPandas())

def checked_probabilities(model, probabilities, rows):
    """Require aligned binary columns before using column one as churn risk."""
    if (list(getattr(model, "classes_", ())) != [0, 1]
            or getattr(probabilities, "shape", None) != (rows, 2) or rows <= 0
            or probabilities.dtype.kind != "f"
            or any(not (0 <= negative <= 1 and 0 <= positive <= 1
                        and math.isclose(float(negative) + float(positive), 1, abs_tol=1e-6))
                   for negative, positive in probabilities)):
        raise ValueError("Invalid registered class probabilities")
    return probabilities[:, 1]


def validation_rank(metrics):
    # F1 alone can select an always-inactive fit when churn is common.
    both = metrics["tn"] > 0 and metrics["tp"] > 0 and metrics["balanced_accuracy"] > .5
    return both, metrics["f1"]


def churn_metrics(model, frame):
    probs = checked_probabilities(model, model.predict_proba(frame[list(model.feature_names_in_)]), len(frame))
    predicted = probs >= .5
    tn,fp,fn,tp = confusion_matrix(frame.churn_label,predicted,labels=[0,1]).ravel()
    return {"precision":float(precision_score(frame.churn_label,predicted,zero_division=0)),
            "recall":float(recall_score(frame.churn_label,predicted,zero_division=0)),
            "balanced_accuracy":float(balanced_accuracy_score(frame.churn_label,predicted)),
            "brier_score":float(brier_score_loss(frame.churn_label,probs)),
            "tn":int(tn),"fp":int(fp),"fn":int(fn),"tp":int(tp),
            "f1": float(f1_score(frame.churn_label, predicted, zero_division=0)),
            "pr_auc": float(average_precision_score(frame.churn_label, probs))}

def validate_candidate(candidate, prevalence, incumbent=None):
    """Use the same untouched cutoff for the prevalence baseline and active model."""
    required_rates = {"pr_auc", "f1", "balanced_accuracy"}
    optional_rates = {"precision", "recall", "brier_score"}
    required_counts = {"tp", "tn"}
    optional_counts = {"fp", "fn"}
    if (not isinstance(candidate, dict) or not (required_rates | required_counts) <= candidate.keys()
            or not candidate.keys() <= (required_rates | optional_rates | required_counts | optional_counts)):
        raise ValueError("Incomplete or unexpected held-out metrics")
    values = [candidate[key] for key in (required_rates | optional_rates) & candidate.keys()]
    if any(type(x) not in (int, float) or not math.isfinite(x) for x in (*values, prevalence)):
        raise ValueError("Nonfinite or malformed held-out metrics")
    if not 0 < prevalence < 1 or any(not 0 <= value <= 1 for value in values):
        raise ValueError("Held-out metrics require valid probability ranges and both classes")
    if any(type(candidate[key]) is not int or not 0 <= candidate[key] <= 2**63 - 1
           for key in (required_counts | optional_counts) & candidate.keys()):
        raise ValueError("Invalid held-out confusion counts")
    # An incumbent comparison with NaN silently passes Python's less-than
    # comparison. Incomplete, malformed, or unavailable evidence is not a
    # permission to replace the verified release.
    if incumbent is not None:
        if not isinstance(incumbent, dict):
            raise ValueError("Invalid incumbent held-out evidence")
        for key in ("pr_auc", "f1"):
            value = incumbent.get(key)
            if type(value) not in (float, int) or not math.isfinite(value) or not 0 <= value <= 1:
                raise ValueError("Invalid incumbent held-out evidence")
    if candidate["pr_auc"] <= prevalence or candidate["f1"] <= 0:
        raise ValueError("Candidate failed the held-out prevalence/positive detection gate")
    if candidate["balanced_accuracy"] <= .5 or min(candidate["tp"],candidate["tn"]) <= 0:
        raise ValueError("Candidate failed held-out two-class detection")
    if incumbent is not None and any(candidate[k] < incumbent[k] - .02 for k in ("pr_auc","f1")):
        raise ValueError("Candidate regressed more than 0.02 against the previous release")

def load_release(payload, *, incumbent_only=False):
    # A direct caller must not bypass the finite-evidence receipt boundary.
    json.dumps(payload, allow_nan=False)
    for name in ("churn_model","segmentation_model"):
        ref = payload[name]
        full_name = f"{ML}.{name}"
        version = str(ref["version"])
        if not re.fullmatch(r"[1-9][0-9]{0,18}", version) or int(version) > 2**63 - 1 or ref["uri"] != f"models:/{full_name}/{version}":
            raise ValueError("Release URI and version mismatch")
        if not isinstance(ref.get("run_id"), str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", ref["run_id"]):
            raise ValueError("Release registration identity, status or run mismatch")
        actual = registry.get_model_version(full_name,ref["version"])
        if (getattr(actual, "name", None) != full_name or str(getattr(actual, "version", "")) != version
                or getattr(actual, "status", None) != "READY"
                or not ref["run_id"] or actual.run_id != ref["run_id"]):
            raise ValueError("Release registration identity, status or run mismatch")
    if payload["segmentation_model"]["run_id"] != payload["churn_model"]["run_id"]:
        raise ValueError("Release models belong to different training runs")
    if payload["anomaly_uri"] != f"runs:/{payload['churn_model']['run_id']}/anomaly_pipeline":
        raise ValueError("Release anomaly artifact must match the approved training run")
    verified_churn = mlflow.sklearn.load_model(payload["churn_model"]["uri"])
    if incumbent_only:
        return verified_churn
    return (verified_churn,
            mlflow.sklearn.load_model(payload["segmentation_model"]["uri"]),
            mlflow.sklearn.load_model(payload["anomaly_uri"]))

def load_scoring_release(payload):
    validate_scoring_metadata(payload)
    models = load_release(payload)
    # Check the profile date inside release selection, while fallback is still possible.
    run_id = payload["churn_model"]["run_id"]
    info = getattr(registry.get_run(run_id), "info", None)
    start_ms = getattr(info, "start_time", None)
    if (getattr(info, "run_id", None) != run_id or getattr(info, "status", None) != "FINISHED"
            or type(start_ms) is not int or not 0 < start_ms <= int(datetime.now(timezone.utc).timestamp() * 1000)):
        raise ValueError("Invalid scoring training run evidence")
    return (*models, datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).date())


def artifact_digest(uri):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(mlflow.artifacts.download_artifacts(artifact_uri=uri,dst_path=tmp))
        if not (path / "MLmodel").is_file():
            raise ValueError("Model directory lacks MLmodel metadata")
        digest = hashlib.sha256()
        for file in sorted(f for f in path.rglob("*") if f.is_file()):
            relative = file.relative_to(path).as_posix()
            if relative == "registered_model_meta" and uri.startswith("models:/"):
                # MLflow 2.22 adds this local YAML after downloading the stored artifacts.
                expected_name,expected_version = uri.removeprefix("models:/").split("/")
                metadata = yaml.safe_load(file.read_text(encoding="utf-8"))
                if metadata.get("model_name")!=expected_name or str(metadata.get("model_version"))!=expected_version:
                    raise ValueError("Downloaded registry metadata does not match requested version")
                continue
            digest.update(relative.encode()+b"\0")
            file_hash = hashlib.sha256()
            with file.open("rb") as stream:
                for block in iter(lambda:stream.read(1024*1024),b""):
                    file_hash.update(block)
            digest.update(file_hash.digest())
        return digest.hexdigest()

def verified_version(name, uri, example):
    allowed = {"churn_model": "churn_pipeline", "segmentation_model": "segmentation_pipeline"}
    path = allowed.get(name)
    match = re.fullmatch(r"runs:/([A-Za-z0-9_-]{1,64})/([A-Za-z0-9_-]+)", uri) if isinstance(uri, str) else None
    if path is None or match is None or match[2] != path:
        raise ValueError("Registry source artifact identity does not match the requested model")
    full_name = f"{ML}.{name}"
    run_id = match[1]

    def version_identity(value):
        identity = str(value)
        if (type(value) not in (int, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
                or int(identity) > 2**63 - 1):
            return None
        return identity
    # UC can finish registration before the client receives its acknowledgement.
    # An interrupted release reuses the exact version for the original training run.
    existing = []
    token = None
    seen_tokens = set()
    seen_versions = set()
    for page_number in range(100):
        try:
            page = registry.search_model_versions(
                f"name = '{full_name}'", max_results=100, page_token=token)
        except MlflowException as exc:
            if exc.error_code != "RESOURCE_DOES_NOT_EXIST" or page_number:
                raise
            break
        if len(page) > 100:
            raise RuntimeError("Registry returned an oversized recovery page")
        for item in page:
            identity = version_identity(getattr(item, "version", None))
            if (getattr(item, "name", None) != full_name or identity is None
                    or identity in seen_versions):
                raise RuntimeError("Registry returned invalid or duplicate version identity")
            seen_versions.add(identity)
            existing.append(item)
        token = getattr(page, "token", None)
        if token is None:
            break
        if (not isinstance(token, str) or not token or len(token) > 4096
                or token in seen_tokens):
            raise RuntimeError("Registry returned an invalid or repeated pagination token")
        seen_tokens.add(token)
    else:
        raise RuntimeError("Registry recovery exceeded its bounded pagination budget")
    matches = sorted((v for v in existing if v.run_id == run_id), key=lambda v: int(v.version))
    usable = [v for v in matches if v.status=="READY"] or [v for v in matches if v.status=="PENDING_REGISTRATION"]
    if len(matches)>=2 and not usable:
        raise RuntimeError(f"{name} exceeded the two registration attempts for this run")
    version = usable[-1] if usable else mlflow.register_model(uri,full_name,await_registration_for=0)
    registry_version = version_identity(getattr(version, "version", None))
    if (getattr(version, "name", None) != full_name or registry_version is None
            or getattr(version, "run_id", None) not in (None, run_id)):
        raise RuntimeError("Registry returned an unexpected registration identity")
    for _ in range(12):
        if version.status!="PENDING_REGISTRATION":
            break
        time.sleep(5)
        version = registry.get_model_version(full_name, registry_version)
        if (getattr(version, "name", None) != full_name or version_identity(getattr(version, "version", None)) != registry_version
                or getattr(version, "run_id", None) not in (None, run_id)):
            raise RuntimeError("Registry polling returned an unexpected version identity")
    if version.status != "READY" or version.run_id != run_id:
        raise RuntimeError(f"{name} v{version.version} status {version.status}: verified run required")
    model_uri = f"models:/{full_name}/{version.version}"
    model = mlflow.sklearn.load_model(model_uri)
    pred = model.predict(example)
    if len(pred) != len(example) or not np.isfinite(pred).all():
        raise ValueError(f"Invalid predictions from {model_uri}")
    checksum = artifact_digest(model_uri)
    if checksum != artifact_digest(uri):
        raise ValueError("Registered files differ from the original training artifacts")
    if name=="churn_model":
        checked_probabilities(model, model.predict_proba(example), len(example))
    return {"uri":model_uri,"version":str(version.version),"run_id":version.run_id,"sha256":checksum}

def rejection_scope(previous):
    # Bind the decision to the policy and exact incumbent, not daily Delta versions.
    identity = [CAT, week.isoformat(), CONFIG_DIGEST, previous]
    return hashlib.sha256(json.dumps(identity, sort_keys=True, allow_nan=False).encode()).hexdigest()


def rejection_code(message):
    return {
        "Candidate failed the held-out prevalence/positive detection gate": "prevalence",
        "Candidate failed held-out two-class detection": "two_class",
        "Candidate regressed more than 0.02 against the previous release": "regression",
    }.get(message)


def train_release(as_of, previous, report_only=False):
    splits = dict(zip(("train","validation","gate","final"), TRAIN_CONFIG["cutoffs_days"]))
    train, validation, gate = [sample(as_of - timedelta(days=splits[name]),name)
                               for name in ("train","validation","gate")]
    if any(set(frame.churn_label.unique()) != {0, 1} for frame in (train, validation, gate)):
        raise ValueError("Temporal evaluation requires both classes in each window")
    models_to_compare = [
        make_pipeline(StandardScaler(), LogisticRegression( random_state=TRAIN_CONFIG["seed"])),
        RandomForestClassifier(n_estimators=TRAIN_CONFIG["forest_trees"], max_depth=TRAIN_CONFIG["forest_depth"], min_samples_leaf=25, random_state=TRAIN_CONFIG["seed"]),
    ]
    candidates = []
    for model in models_to_compare:
        model.fit(train[CHURN_FEAT], train.churn_label)
        candidates.append((churn_metrics(model, validation), model))
    validation_metrics, churn = max(candidates, key=lambda result: validation_rank(result[0]))
    # Track winning algorithm name for downstream consumers (R07)
    churn_algorithm_name = type(churn).__name__
    if hasattr(churn, "named_steps") and "standardscaler" in churn.named_steps:
        # It's a Pipeline, get the final estimator name
        churn_algorithm_name = type(list(churn.named_steps.values())[-1]).__name__
    development = pd.concat([train, validation], ignore_index=True)
    # Freeze the validation-selected fit before loading either holdout.
    gate_metrics = churn_metrics(churn, gate)
    prevalence = float(gate.churn_label.mean())
    incumbent_scores = None
    if previous is not None:
        incumbent = load_release(previous, incumbent_only=True)
        incumbent_scores = churn_metrics(incumbent, gate)
    gate_reason = None
    try:
        validate_candidate(gate_metrics, prevalence, incumbent_scores)
    except ValueError as error:
        gate_reason = str(error)
        if not report_only:
            # A rejected weekly fit must leave reviewable evidence without opening
            # final outcomes or creating a recoverable model release.
            with mlflow.start_run(run_name="retail_rejected_training_candidate") as rejected:
                mlflow.log_dict({
                    "mlflow_run_id":rejected.info.run_id, "mode":"release",
                    "churn_algorithm_name":churn_algorithm_name, "validation_metrics":validation_metrics,
                    "gate_passed":False, "gate_reason":gate_reason,
                    "gate_cutoff":str(as_of-timedelta(days=splits["gate"])),
                    "gate_sample_size":len(gate), "gate_prevalence":prevalence,
                    "gate_metrics":gate_metrics, "incumbent_gate_metrics":incumbent_scores,
                    "incumbent_version":previous["churn_model"]["version"] if previous else None,
                    "configuration_digest":CONFIG_DIGEST, "feature_delta_versions":source_versions,
                    "curation_version":curation_version, "publication_id":publication_id,
                }, "evaluation/gate_rejection.json")
                mlflow.set_tag("promotion_gate","rejected")
                code = rejection_code(gate_reason)
                if previous is not None and code is not None:
                    mlflow.set_tag("rejection_code", code)
                    mlflow.set_tag("weekly_rejection", rejection_scope(previous))
            raise
    # The gate decision is frozen before the final window is evaluated.
    test = sample(as_of - timedelta(days=splits["final"]),"final")
    metrics = churn_metrics(churn, test)
    cohorts = {}
    for key,group in test.groupby(pd.cut(test.orders_90d,[-1,0,3,float("inf")],labels=["inactive","light","frequent"]),observed=True):
        cohorts[str(key)] = {"count":len(group),"prevalence":float(group.churn_label.mean())}
        if group.churn_label.nunique()==2:
            cohorts[str(key)].update(churn_metrics(churn,group))
    run_name = "retail_temporal_evaluation" if report_only else "retail_temporal_release"
    with mlflow.start_run(run_name=run_name) as run:
        run_id = run.info.run_id
        cutoffs = {key:str(as_of-timedelta(days=days)) for key,days in
                   zip(("train","validation","gate","final"),TRAIN_CONFIG["cutoffs_days"])}
        report = {"mlflow_run_id":run_id,"mode":"evaluate_only" if report_only else "release",
                  "configuration_digest":CONFIG_DIGEST,"data_through":str(as_of),
                  "curation_version":curation_version,"publication_id":publication_id,
                  "feature_delta_versions":source_versions,"cutoffs":cutoffs,
                  "sample_sizes":{"train":len(train),"validation":len(validation),"gate":len(gate),"final":len(test)},
                  "validation_metrics":validation_metrics,
                  "gate_passed":gate_reason is None,"gate_reason":gate_reason,"gate_prevalence":prevalence,
                  "gate_metrics":gate_metrics,"incumbent_gate_metrics":incumbent_scores,
                  "incumbent_version":previous["churn_model"]["version"] if previous else None,
                  "churn_algorithm_name":churn_algorithm_name,"segmentation_k":TRAIN_CONFIG["frequency_groups"],
                  "final_metrics":metrics,"final_cohorts":cohorts,
                  "incumbent_final_metrics":churn_metrics(incumbent,test) if previous else None}
        mlflow.log_dict(report,"evaluation/report.json")
        mlflow.log_params({"label":"no_order_next_30d","as_of":str(as_of),"mode":report["mode"],
                           "configuration_digest":CONFIG_DIGEST,**{k+"_cutoff":v for k,v in cutoffs.items()}})
        mlflow.log_metrics({"test_"+k:v for k,v in metrics.items()})
        mlflow.log_metric("gate_prevalence_baseline_pr_auc",prevalence)
        if incumbent_scores:
            mlflow.log_metrics({"incumbent_gate_"+k:v for k,v in incumbent_scores.items()})
        mlflow.set_tag("promotion_gate","passed" if gate_reason is None else "rejected")
        if report_only:
            return run_id

        segment = make_pipeline(StandardScaler(),KMeans(n_clusters=TRAIN_CONFIG["frequency_groups"],
                                random_state=TRAIN_CONFIG["seed"],n_init=10))
        segment.fit(development[FEAT])
        anomaly = make_pipeline(StandardScaler(),IsolationForest(contamination=TRAIN_CONFIG["anomaly_contamination"],
                                 random_state=TRAIN_CONFIG["seed"]))
        anomaly.fit(development[FEAT])
        example = validation[CHURN_FEAT].head(3)
        for path, model in [("churn_pipeline", churn), ("segmentation_pipeline", segment), ("anomaly_pipeline", anomaly)]:
            mlflow.sklearn.log_model(model, artifact_path=path, input_example=example[list(model.feature_names_in_)])
        run_id = run.info.run_id
        centres = development.assign(cluster=segment.predict(development[FEAT])).groupby("cluster").orders_90d.mean()
        metadata = {
            "training_data_through":str(as_of),"gate_prevalence":prevalence,
            "configuration_digest":CONFIG_DIGEST,"training_config":TRAIN_CONFIG,"final_cohorts":cohorts,"gate_metrics":gate_metrics,
            "incumbent_gate_metrics": incumbent_scores,
            "incumbent_final_metrics": report["incumbent_final_metrics"], "labels": {str(cluster): label for cluster, label in zip(centres.sort_values().index, ["Low frequency","Medium frequency","High frequency"])},
            "churn_algorithm_name":churn_algorithm_name,
            "segmentation_k":TRAIN_CONFIG["frequency_groups"],
            "baseline_orders_90d": float(development.orders_90d.mean()),
            "baseline_sd_orders_90d": float(development.orders_90d.std()), **metrics,
            "example": example.to_dict(orient="records"),
        }
        mlflow.set_tags({"release_metadata":json.dumps(metadata),"release_key":release_key})
    return run_id

def publish_release(run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", run_id):
        raise ValueError("Invalid approved training run identity")
    training = registry.get_run(run_id)
    info = getattr(training, "info", None)
    tags = getattr(getattr(training, "data", None), "tags", None)
    if (getattr(info, "run_id", None) != run_id or getattr(info, "status", None) != "FINISHED"
            or not isinstance(tags, dict) or tags.get("release_key") != release_key
            or "weekly_rejection" in tags or "rejection_code" in tags
            or tags.get("promotion_gate") != "passed"):
        raise ValueError("Training run is not an approved source for this weekly release")
    metadata = decode_model_release(tags.get("release_metadata"))
    records = metadata.pop("example", None)
    if (not isinstance(records, list) or not 1 <= len(records) <= 3
            or any(not isinstance(record, dict) or set(record) != set(CHURN_FEAT)
                   or any(type(value) not in (int, float) for value in record.values())
                   for record in records)):
        raise ValueError("Missing or invalid training artifact verification examples")
    validate_scoring_metadata(metadata)
    examples = pd.DataFrame(records)
    result = dict(metadata)
    for name,path in [("churn_model","churn_pipeline"),("segmentation_model","segmentation_pipeline")]:
        uri = f"runs:/{run_id}/{path}"
        expected = mlflow.sklearn.load_model(uri)
        example = examples[list(expected.feature_names_in_)]
        reference = verified_version(name, uri, example)
        persisted = mlflow.sklearn.load_model(reference["uri"])
        np.testing.assert_array_equal(expected.predict(example), persisted.predict(example))
        result[name] = reference
    result["anomaly_uri"] = f"runs:/{run_id}/anomaly_pipeline"
    if not np.isfinite(mlflow.sklearn.load_model(result["anomaly_uri"]).predict(examples[FEAT])).all():
        raise ValueError("Anomaly artifact smoke test failed")
    return result

# COMMAND ----------

# Publish the complete verified set in one Delta transaction. Retry an already
# committed week by reading its release record. The job permits one active run.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.verified_releases
 (release_week DATE, payload STRING, published_at TIMESTAMP) USING DELTA""")
# Consecutive committed dates certify zero-activity days. A recent order alone
# cannot establish that its preceding lookback or a subsequent label is complete.
bounds = spark.sql(f"""
    WITH dates AS (
      SELECT DISTINCT business_date FROM {OPS}.ingestion_date_coverage WHERE business_date<=current_date()
    ), numbered AS (
      SELECT business_date, date_sub(business_date,CAST(row_number() OVER (ORDER BY business_date) AS INT)) AS grp FROM dates
    ), spans AS (
      SELECT max(business_date) AS last_day,count(*) AS days FROM numbered GROUP BY grp
    )
    SELECT max(IF(days>=90,last_day,NULL)) AS score_through,
           max(IF(days>=210,last_day,NULL)) AS train_through FROM spans
""").first()
as_of = bounds.score_through
if as_of is None:
    raise ValueError("No uninterrupted 90-day interval for scoring")
if not evaluation_only:
    require_forecast_coverage(spark, OPS, as_of)
    forecast_versions = pinned_forecast_versions(
        spark, CAT, source_versions["fact_orders"], (curation_version, publication_id), published_input
    )
week = started.date() - timedelta(days=started.weekday())


def verified_week_payload(row):
    """A release week must identify exactly one immutable receipt."""
    if row is None or row.copies != 1 or not isinstance(row.payload, str):
        raise RuntimeError("Missing or ambiguous weekly release receipt")
    try:
        return decode_model_release(row.payload)
    except (TypeError, ValueError, RecursionError) as exc:
        raise RuntimeError("Malformed weekly release receipt") from exc


release_rows = spark.sql(f"""SELECT release_week,count(*) AS copies,max(payload) AS payload
  FROM {ML}.verified_releases WHERE release_week<=:week
  GROUP BY release_week ORDER BY release_week DESC LIMIT 2""", args={"week":week}).collect()
current_row = next((r for r in release_rows if r.release_week==week), None)
previous_row = next((r for r in release_rows if r.release_week<week), None)

def previous_release():
    return verified_week_payload(previous_row) if previous_row is not None else None

class AmbiguousTrainingCandidate(RuntimeError):
    """Recovery cannot prove which training evidence owns a weekly release."""


def finished_training_candidate(experiment_id):
    trained = registry.search_runs([experiment_id],
        filter_string=f"tags.release_key = '{release_key}' AND attributes.status = 'FINISHED'",
        max_results=2, order_by=["attributes.start_time DESC"])
    if len(trained) > 1 or getattr(trained, "token", None):
        raise AmbiguousTrainingCandidate("Multiple finished training candidates for the weekly release")
    if not trained:
        return None
    run_id = trained[0].info.run_id
    if not isinstance(run_id, str) or not run_id.strip() or run_id != run_id.strip():
        raise AmbiguousTrainingCandidate("Invalid finished training candidate identity")
    return run_id


def weekly_rejection(experiment_id, previous):
    key = rejection_scope(previous)
    runs = registry.search_runs([experiment_id],
        filter_string=f"tags.weekly_rejection = '{key}' AND attributes.status = 'FINISHED'",
        max_results=2, order_by=["attributes.start_time DESC"])
    if len(runs) > 1 or getattr(runs, "token", None):
        raise AmbiguousTrainingCandidate("Ambiguous weekly quality decisions")
    if not runs:
        return None
    info, tags = runs[0].info, runs[0].data.tags
    monday = (started - timedelta(days=started.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    code = tags.get("rejection_code")
    if (info.status != "FINISHED" or not isinstance(info.run_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", info.run_id)
            or type(info.start_time) is not int or type(info.end_time) is not int
            or not int(monday.timestamp()*1000) <= info.start_time <= info.end_time <= int(started.timestamp()*1000)
            or "release_key" in tags or "release_metadata" in tags
            or tags.get("weekly_rejection") != key or tags.get("promotion_gate") != "rejected"
            or code not in ("prevalence", "two_class", "regression")):
        raise AmbiguousTrainingCandidate("Invalid weekly quality decision")
    return f"Candidate failed weekly gate ({code}, run {info.run_id})"


def get_or_train():
    if current_row is not None:
        return verified_week_payload(current_row)
    if bounds.train_through is None:
        raise ValueError("No uninterrupted 210-day interval for temporal training")
    experiment = registry.get_experiment_by_name(dbutils.widgets.get("mlflow_experiment"))
    run_id = finished_training_candidate(experiment.experiment_id)
    previous = previous_release()
    if previous is not None:
        decision = weekly_rejection(experiment.experiment_id, previous)
        if decision:
            if run_id is not None:
                raise AmbiguousTrainingCandidate("Conflicting approved and rejected training decisions")
            raise ValueError(decision)
    if run_id is None:
        run_id = train_release(bounds.train_through, previous)
    if published_input() != (curation_version,publication_id):
        raise RuntimeError("Curation publication changed before registration")
    candidate = publish_release(run_id)
    if published_input() != (curation_version, publication_id):
        raise AmbiguousTrainingCandidate("Curation publication changed during registration")
    spark.sql(f"""MERGE INTO {ML}.verified_releases t USING
        (SELECT :week AS release_week, :payload AS payload) s ON t.release_week=s.release_week
        WHEN NOT MATCHED THEN INSERT (release_week,payload,published_at) VALUES(s.release_week,s.payload,current_timestamp())""",
        args={"week": week, "payload": json.dumps(candidate)})
    row = spark.sql(f"""SELECT count(*) AS copies,max(payload) AS payload
        FROM {ML}.verified_releases WHERE release_week=:week""",args={"week":week}).first()
    # The insert-only MERGE may have lost a race to another publisher.
    observed = verified_week_payload(row)
    if json.dumps(observed, sort_keys=True, allow_nan=False) != json.dumps(candidate, sort_keys=True, allow_nan=False):
        raise AmbiguousTrainingCandidate("Weekly release differs from the verified candidate")
    return observed

def classify_release_fallback(error, stage):
    """Use reviewed codes only; provider exception text may contain secrets."""
    if not isinstance(error, ValueError):
        return type(error).__name__
    message = str(error)
    code = rejection_code(message)
    if code is not None:
        return f"gate_{code}"
    weekly = re.fullmatch(r"Candidate failed weekly gate \((prevalence|two_class|regression), run ([a-zA-Z0-9_-]{1,64})\)", message)
    if weekly:
        return f"weekly_gate_{weekly[1]}:{weekly[2]}"
    reviewed = {
        "No uninterrupted 210-day interval for temporal training": "training_window_incomplete",
        "Temporal evaluation requires both classes in each window": "training_window_single_class",
        "Incomplete or unexpected held-out metrics": "gate_metrics_shape_invalid",
        "Nonfinite or malformed held-out metrics": "gate_metrics_values_invalid",
        "Held-out metrics require valid probability ranges and both classes": "gate_metrics_range_invalid",
        "Invalid held-out confusion counts": "gate_confusion_counts_invalid",
        "Invalid incumbent held-out evidence": "incumbent_gate_evidence_invalid",
        "Release URI and version mismatch": "registry_uri_mismatch",
        "Release registration identity, status or run mismatch": "registry_receipt_mismatch",
        "Release models belong to different training runs": "release_training_run_mismatch",
        "Release anomaly artifact must match the approved training run": "release_anomaly_identity_mismatch",
        "Model directory lacks MLmodel metadata": "artifact_metadata_missing",
        "Downloaded registry metadata does not match requested version": "artifact_metadata_mismatch",
        "Registered files differ from the original training artifacts": "artifact_content_mismatch",
        "Invalid registered class probabilities": "artifact_predictions_invalid",
        "Anomaly artifact smoke test failed": "anomaly_artifact_smoke_failed",
    }
    return reviewed.get(message, f"{stage}_value_error")


def select_release(select_current, read_previous, loader):
    stage = "candidate"
    try:
        payload = select_current()
        stage = "release_load"
        return payload, loader(payload), None
    except AmbiguousTrainingCandidate:
        # Ambiguous input cannot produce correct release or fallback provenance.
        raise
    except Exception as exc:
        previous = read_previous()
        if previous is None:
            raise
        # The fallback must load all three original artifacts. Its provenance is
        # written to today's rows and the failed candidate is never marked active.
        return previous, loader(previous), classify_release_fallback(exc, stage)

input_digest = hashlib.sha256(json.dumps(source_versions,sort_keys=True).encode()).hexdigest()
release_key = f"{CONFIG_DIGEST}-{CAT}-{week.isoformat()}-{bounds.train_through}-{input_digest}"
if evaluation_only:
    if bounds.train_through is None:
        raise ValueError("No uninterrupted 210-day interval for temporal evaluation")
    incumbent = verified_week_payload(current_row) if current_row is not None else previous_release()
    evaluation_run = train_release(bounds.train_through,incumbent,report_only=True)
    dbutils.notebook.exit(json.dumps({"mlflow_run_id":evaluation_run,"report":"evaluation/report.json"}))
# A second scorer may publish while this run verifies models or computes predictions.
# Remember absence as well as identity so a concurrent first install cannot be overwritten.

active_table = f"{ML}.churn_predictions"
active_predecessor = table_pin(spark, active_table) if spark.catalog.tableExists(active_table) else None
release, (churn, segment, anomaly, release_date), fallback_reason = select_release(get_or_train, previous_release, load_scoring_release)
def score_batches(frames):
    for frame in frames:
        for start in range(0, len(frame), 512):
            part = frame.iloc[start:start+512]
            values = part[FEAT]
            probs = checked_probabilities(churn, churn.predict_proba(part[list(churn.feature_names_in_)]), len(part))
            clusters = segment.predict(values)
            yield pd.DataFrame({"customer_id":part.customer_id.to_numpy(), "churn_probability":probs,
                                "churn_predicted":(probs>=.5).astype(int), "cluster":clusters,
                                "anomaly_score_raw":-anomaly.decision_function(values),
                                "is_anomaly":(anomaly.predict(values)==-1).astype(int),
                                **{f:part[f].to_numpy() for f in FEAT},
                                "tenure_days":part.tenure_days.to_numpy() if "tenure_days" in churn.feature_names_in_ else None})

schema = "customer_id string, churn_probability double, churn_predicted int, cluster int, anomaly_score_raw double, is_anomaly int, orders_90d long, active_days_90d long, recency_days long, orders_30d long, tenure_days long"
predictions = (features(as_of).mapInPandas(score_batches, schema)
               .withColumn("model_version", F.lit(release["churn_model"]["version"]))
               .withColumn("model_run_id", F.lit(release["churn_model"]["run_id"]))
               .withColumn("segmentation_version", F.lit(release["segmentation_model"]["version"]))
               .withColumn("feature_cutoff", F.lit(as_of))
               .withColumn("scoring_publication_id", F.lit(publication_id))
               .withColumn("scoring_orders_version", F.lit(source_versions["fact_orders"]).cast("long"))
               .withColumn("scoring_customers_version", F.lit(source_versions["dim_customers"]).cast("long"))
               .withColumn("actual_churn", F.lit(None).cast("int"))
               .withColumn("scored_at", F.current_timestamp()))
from retail_score_contract import output_queries, publish_scores, verified_summary_count

labels = F.create_map(*[F.lit(v) for k,label in release["labels"].items() for v in (int(k),label)])
candidate = (predictions.withColumn("segment_label",labels[F.col("cluster")])
             .withColumn("scoring_run_id",F.lit(RUN_ID)))
stage_table = f"{ML}.score_staging"

def stage_scores():
    if spark.catalog.tableExists(active_table) != (active_predecessor is not None):
        raise RuntimeError("The active score table appeared or disappeared before staging")
    if active_predecessor is not None:
        if table_pin(spark, active_table) != active_predecessor:
            raise RuntimeError("Unsafe active score generation before staging")
        if (spark.catalog.tableExists(stage_table)
                and table_pin(spark, stage_table)["table_id"] == active_predecessor["table_id"]):
            raise RuntimeError("Unsafe active score or staging table identity")
    # One shared staging commit. Pin it before any reconciliation or publication.
    candidate.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(stage_table)
    return table_pin(spark, stage_table)

def reconcile_stage(stage_pin):
    stage_source = f"{stage_table} VERSION AS OF {stage_pin['version']}"
    uses_tenure = bool("tenure_days" in churn.feature_names_in_)
    counts = spark.sql(f"""SELECT count(*) n,count(DISTINCT customer_id) unique_ids,
      count_if((:uses_tenure AND (tenure_days IS NULL OR tenure_days < 0)) OR
      (NOT :uses_tenure AND tenure_days IS NOT NULL) OR scoring_run_id <> :run OR scoring_run_id IS NULL OR segment_label IS NULL OR
      NOT (segment_label <=> CASE cluster WHEN 0 THEN :label0 WHEN 1 THEN :label1 WHEN 2 THEN :label2 END) OR
      churn_probability IS NULL OR isnan(churn_probability) OR churn_probability NOT BETWEEN 0 AND 1 OR
      NOT (churn_predicted <=> CASE WHEN churn_probability >= 0.5 THEN 1 ELSE 0 END) OR
      anomaly_score_raw IS NULL OR isnan(anomaly_score_raw)
      OR abs(anomaly_score_raw) = CAST('Infinity' AS DOUBLE)
      OR NOT (is_anomaly <=> CASE WHEN anomaly_score_raw > 0 THEN 1 ELSE 0 END)
      OR NOT (model_run_id <=> :modelrun)
      OR NOT (model_version <=> :churn_version) OR NOT (segmentation_version <=> :segment_version)
      OR NOT (feature_cutoff <=> :cutoff) OR NOT (scoring_publication_id <=> :publication)
      OR NOT (scoring_orders_version <=> :orders_version) OR NOT (scoring_customers_version <=> :customers_version)) bad
      FROM {stage_source}""",args={"uses_tenure":uses_tenure,"run":RUN_ID,"modelrun":release["churn_model"]["run_id"],
      "label0":release["labels"]["0"],"label1":release["labels"]["1"],"label2":release["labels"]["2"],
      "churn_version":release["churn_model"]["version"],"segment_version":release["segmentation_model"]["version"],
      "cutoff":as_of,"publication":publication_id,"orders_version":source_versions["fact_orders"],
      "customers_version":source_versions["dim_customers"]}).first()
    if counts.n == 0 or counts.n != counts.unique_ids or counts.bad:
        raise ValueError("Staged score coverage, probabilities or provenance failed")
    columns = ["customer_id", *FEAT]
    if uses_tenure:
        columns.append("tenure_days")
    expected = features(as_of).select(*columns)
    actual = spark.sql(f"SELECT {', '.join(columns)} FROM {stage_source}")
    if expected.subtract(actual).take(1) or actual.subtract(expected).take(1):
        raise ValueError("Staged customer keys or features differ from the pinned inputs")

    return counts.n

def commit_stage(stage_pin):
    if table_pin(spark, stage_table) != stage_pin:
        raise RuntimeError("Score staging changed during reconciliation")
    stage_source = f"{stage_table} VERSION AS OF {stage_pin['version']}"
    if published_input()!=(curation_version,publication_id):
        raise RuntimeError("Curation publication changed before scoring publication")
    # Check the destination independently of the pinned candidate. This detects
    # changes observed before the final statement, not an exclusive writer lock.
    exists = spark.catalog.tableExists(active_table)
    if exists != (active_predecessor is not None):
        raise RuntimeError("The active score table appeared or disappeared during scoring")
    expected_destination = active_predecessor
    if exists:
        columns = set(spark.table(active_table).columns)
        additions = {"segment_label":"STRING","scoring_run_id":"STRING","active_days_90d":"BIGINT","recency_days":"BIGINT","orders_30d":"BIGINT","tenure_days":"BIGINT",
                     "scoring_publication_id":"STRING","scoring_orders_version":"BIGINT","scoring_customers_version":"BIGINT"}
        missing = [f"{name} {kind}" for name,kind in additions.items() if name not in columns]
        if table_pin(spark, active_table) != active_predecessor:
            raise RuntimeError("The active score generation changed before publication")
        if missing:
            spark.sql(f"ALTER TABLE {active_table} ADD COLUMNS ({','.join(missing)})")
            expected_destination = {**active_predecessor, "version": active_predecessor["version"] + 1}
            if table_pin(spark, active_table) != expected_destination:
                raise RuntimeError("Unexpected active score generation after adding columns")
        statement = f"INSERT OVERWRITE TABLE {active_table} BY NAME SELECT * FROM {stage_source}"
    else:
        statement = f"CREATE TABLE {active_table} USING DELTA AS SELECT * FROM {stage_source}"
    # VERSION AS OF alone cannot distinguish a replacement physical table
    # with the same version number during destination checks or schema changes.
    if table_pin(spark, stage_table) != stage_pin:
        raise RuntimeError("Score staging changed during destination preparation")
    if published_input() != (curation_version, publication_id):
        raise RuntimeError("Curation publication changed during score destination preparation")
    if (spark.catalog.tableExists(active_table) != exists
            or (exists and table_pin(spark, active_table) != expected_destination)):
        raise RuntimeError("The active score generation changed during destination preparation")
    spark.sql(statement)

expected_rows = publish_scores(stage_scores, reconcile_stage, commit_stage)
active_pin = table_pin(spark, active_table)
if active_predecessor is not None and (
        active_pin["table_id"] != active_predecessor["table_id"]
        or active_pin["version"] <= active_predecessor["version"]):
    raise RuntimeError("Score publication did not advance the original active table")
score_source = f"{active_table} VERSION AS OF {active_pin['version']}"
active = spark.sql(f"""SELECT count(*) AS n,
 count_if(NOT(scoring_run_id <=> :run)) AS foreign_rows
 FROM {score_source}""", args={"run":RUN_ID}).first()
if active.n != expected_rows or active.foreign_rows:
    raise RuntimeError("Published score generation differs from the reconciled stage")
if (table_pin(spark, active_table) != active_pin
        or published_input() != (curation_version, publication_id)):
    raise RuntimeError("Scoring or curation generation changed during score readback")
for name, query in output_queries(active_table).items():
    output_schema = "retail_ml" if name in {"customer_segments","anomaly_scores"} else "retail_monitoring" if name=="anomaly_events" else "retail_gold"
    spark.sql(f"CREATE VIEW IF NOT EXISTS {CAT}.{output_schema}.active_{name} AS {query}")

# One statement computes all dashboard score metrics from one canonical Delta snapshot.
from retail_score_contract import ensure_monitoring_view
ensure_monitoring_view(spark, CAT)

# COMMAND ----------

# Seasonal demand_forecast baseline, not a calibrated forecast. Explicit zero-sale
# days participate in each weekday mean and each of three 7-day backtest windows.
forecast_sql = f"""
 WITH dates AS (SELECT explode(sequence(date_sub(:as_of,{FORECAST_HISTORY_DAYS - 1}),
                                      date_add(:as_of,{FORECAST_TARGET_DAYS}))) AS d),
 sales AS (SELECT i.product_id,o.order_date AS d,sum(i.quantity) AS units FROM ml_input_fact_order_items i
 JOIN ml_input_fact_orders o USING(order_id)
 WHERE o.order_date BETWEEN date_sub(:as_of,{FORECAST_HISTORY_DAYS - 1}) AND :as_of
 AND o.order_status <> 'Cancelled' GROUP BY i.product_id,o.order_date),
 panel AS (SELECT p.product_id,d.d,IF(d.d<=:as_of,coalesce(s.units,0),NULL) AS units FROM ml_input_dim_products p
 CROSS JOIN dates d LEFT JOIN sales s ON s.product_id=p.product_id AND s.d=d.d),
 origins AS (SELECT explode(array(:as_of,date_sub(:as_of,7),date_sub(:as_of,14),date_sub(:as_of,21),date_sub(:as_of,28))) AS origin),
 weekday_mean AS (SELECT product_id,origin,dayofweek(d) AS weekday,avg(units) AS seasonal,
 max_by(units,d) AS last_week, avg(avg(units)) OVER(PARTITION BY product_id,origin) AS flat
 FROM panel CROSS JOIN origins WHERE d BETWEEN date_sub(origin,55) AND origin GROUP BY product_id,origin,dayofweek(d)),
 daily AS (SELECT p.*,w.origin,w.seasonal,w.last_week,w.flat FROM panel p JOIN weekday_mean w
 ON w.product_id=p.product_id AND w.weekday=dayofweek(p.d) AND p.d>w.origin
 AND p.d<=date_add(w.origin,IF(w.origin=:as_of,{FORECAST_TARGET_DAYS},7))),
 errors AS (SELECT product_id,
 avg(IF(origin<date_sub(:as_of,7),abs(seasonal-units),NULL)) AS seasonal_mae,
 avg(IF(origin<date_sub(:as_of,7),abs(flat-units),NULL)) AS flat_mae,
 avg(IF(origin<date_sub(:as_of,7),abs(last_week-units),NULL)) AS last_week_mae,
 count(DISTINCT IF(origin<date_sub(:as_of,7) AND units IS NOT NULL,d,NULL)) AS backtest_days,
 count(DISTINCT IF(origin=date_sub(:as_of,7) AND units IS NOT NULL,d,NULL)) AS holdout_days,
 count(DISTINCT IF(origin=:as_of,d,NULL)) AS forecast_days,
 sum(IF(origin=:as_of,seasonal,0)) AS seasonal_units,
 sum(IF(origin=date_sub(:as_of,7),units,0)) AS holdout_units,
 sum(IF(origin=date_sub(:as_of,7),abs(flat-units),0)) AS flat_abs,
 sum(IF(origin=date_sub(:as_of,7),abs(seasonal-units),0)) AS seasonal_abs,
 sum(IF(origin=date_sub(:as_of,7),abs(last_week-units),0)) AS last_abs,
 avg(IF(origin=date_sub(:as_of,7),flat-units,NULL)) AS flat_bias,
 avg(IF(origin=date_sub(:as_of,7),seasonal-units,NULL)) AS seasonal_bias,
 avg(IF(origin=date_sub(:as_of,7),last_week-units,NULL)) AS last_bias,
 sum(IF(origin=:as_of,flat,0)) AS flat_units,sum(IF(origin=:as_of,last_week,0)) AS last_week_units
 FROM daily GROUP BY product_id)
 SELECT product_id,'next_30d' AS forecast_period,
 CAST(round(CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN flat_units
 WHEN seasonal_mae<=last_week_mae THEN seasonal_units ELSE last_week_units END) AS BIGINT) AS predicted_units,
 least(seasonal_mae,flat_mae,last_week_mae) AS backtest_mae,backtest_days,
 CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN '8_week_mean'
 WHEN seasonal_mae<=last_week_mae THEN '8_week_weekday_mean' ELSE 'last_week_repeat' END AS forecast_method,
 seasonal_mae,flat_mae,last_week_mae,holdout_units,holdout_days,
 CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN flat_abs WHEN seasonal_mae<=last_week_mae THEN seasonal_abs ELSE last_abs END / nullif(holdout_units,0) AS holdout_wape,
 CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN flat_bias WHEN seasonal_mae<=last_week_mae THEN seasonal_bias ELSE last_bias END AS holdout_mean_signed_error,
 current_timestamp() AS generated_at, forecast_days,
 :as_of AS forecast_origin, date_add(:as_of,1) AS forecast_start, date_add(:as_of,{FORECAST_TARGET_DAYS}) AS forecast_end,
 date_sub(:as_of,{FORECAST_HISTORY_DAYS - 1}) AS source_start, :curation_version AS curation_version,
 :publication_id AS curation_publication_id, CAST(:orders_version AS BIGINT) AS orders_delta_version,
 CAST(:order_items_version AS BIGINT) AS order_items_delta_version,
 CAST(:products_version AS BIGINT) AS products_delta_version
 FROM errors"""
publish_forecast(
    spark, f"{ML}.demand_forecast", forecast_sql, as_of, forecast_versions,
    (curation_version, publication_id), published_input,
)

# Keep a deterministic, bounded sample per scoring date for delayed observation.
# Do not assign a label until 30 subsequent calendar days are observable.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.churn_monitor_sample (
 feature_cutoff DATE, model_version STRING, customer_id STRING,
 predicted INT, actual INT, observed_through DATE,
 scoring_run_id STRING, model_run_id STRING, scoring_publication_id STRING) USING DELTA""")
# Only the first published prediction per customer, version and cutoff is
# eligible for delayed evaluation. Legacy rows have no recoverable run identity.
# A rescore may have different eligible keys. Count retained rows first and
# rank at most 1,000 unseen candidates to fill the remaining cohort capacity.
sample_lineage = ("scoring_run_id", "model_run_id", "scoring_publication_id")
sample_columns = spark.table(f"{ML}.churn_monitor_sample").columns
additions = [f"{name} STRING" for name in sample_lineage if name not in sample_columns]
if additions:
    spark.sql(f"ALTER TABLE {ML}.churn_monitor_sample ADD COLUMNS ({','.join(additions)})")
spark.sql(f"""MERGE INTO {ML}.churn_monitor_sample t USING (
 WITH sampled AS (
  SELECT customer_id FROM {ML}.churn_monitor_sample
  WHERE feature_cutoff=:cutoff AND model_version=:version
 ), pending AS (
  SELECT feature_cutoff,model_version,customer_id,churn_predicted AS predicted,
         scoring_run_id,model_run_id,scoring_publication_id
  FROM {score_source} candidate
  WHERE NOT EXISTS (SELECT 1 FROM sampled WHERE sampled.customer_id=candidate.customer_id)
  ORDER BY xxhash64(customer_id),customer_id LIMIT 1000
 )
 SELECT * FROM (
  SELECT pending.*,row_number() OVER (PARTITION BY feature_cutoff,model_version ORDER BY xxhash64(customer_id),customer_id) AS slot FROM pending
 ) ranked WHERE slot <= 1000 - (SELECT count(*) FROM sampled)) s
 ON t.feature_cutoff=s.feature_cutoff AND t.model_version=s.model_version AND t.customer_id=s.customer_id
 WHEN NOT MATCHED THEN INSERT (feature_cutoff,model_version,customer_id,predicted,actual,observed_through,
   scoring_run_id,model_run_id,scoring_publication_id) VALUES(s.feature_cutoff,s.model_version,s.customer_id,s.predicted,NULL,NULL,
   s.scoring_run_id,s.model_run_id,s.scoring_publication_id)""",
 args={"cutoff":as_of, "version":release["churn_model"]["version"]})
spark.sql(f"""MERGE INTO {ML}.churn_monitor_sample t USING (
 WITH cutoffs AS (SELECT DISTINCT feature_cutoff FROM {ML}.churn_monitor_sample
 WHERE date_add(feature_cutoff,30)<=current_date()), complete AS (
 SELECT c.feature_cutoff FROM cutoffs c JOIN {OPS}.ingestion_date_coverage d
 ON d.business_date>c.feature_cutoff AND d.business_date<=date_add(c.feature_cutoff,30)
 GROUP BY c.feature_cutoff HAVING count(DISTINCT d.business_date)=30)
 SELECT s.feature_cutoff,s.model_version,s.customer_id,
 IF(max(c.feature_cutoff) IS NULL,NULL,CAST(count(o.order_id)=0 AS INT)) AS actual
 FROM {ML}.churn_monitor_sample s LEFT JOIN complete c USING(feature_cutoff)
 LEFT JOIN ml_input_fact_orders o
 ON c.feature_cutoff IS NOT NULL AND o.customer_id=s.customer_id AND o.order_date>s.feature_cutoff AND o.order_date<=date_add(s.feature_cutoff,30)
 GROUP BY s.feature_cutoff,s.model_version,s.customer_id) obs
 ON t.feature_cutoff=obs.feature_cutoff AND t.model_version=obs.model_version AND t.customer_id=obs.customer_id
 WHEN MATCHED AND NOT (t.actual <=> obs.actual) THEN UPDATE SET actual=obs.actual,observed_through=IF(obs.actual IS NULL,NULL,date_add(obs.feature_cutoff,30))""")
spark.sql(f"""CREATE OR REPLACE TABLE {CAT}.retail_gold.model_monitoring AS WITH current_metrics AS (SELECT
 scoring_run_id,model_version,model_run_id,max(feature_cutoff) AS feature_cutoff,max(scored_at) AS scored_at,count(*) AS scored_customers,
 datediff(current_date(),max(feature_cutoff)) AS source_age_days,avg(churn_probability) AS mean_churn_probability,
 (avg(orders_90d)-:baseline)/nullif(:sd,0) AS orders_mean_shift_sd,:f1 AS held_out_f1,:ap AS held_out_pr_auc
 FROM {score_source} GROUP BY scoring_run_id,model_version,model_run_id), observed AS (
 SELECT model_version,feature_cutoff,COUNT(*) AS matured_sample_size,
  2.0*COUNT_IF(actual=1 AND predicted=1)/
   nullif(SUM(actual)+SUM(predicted),0) AS matured_f1
 FROM {ML}.churn_monitor_sample WHERE actual IS NOT NULL GROUP BY model_version,feature_cutoff)
 SELECT c.*,coalesce(o.matured_sample_size,0) AS matured_sample_size,o.matured_f1
 FROM current_metrics c LEFT JOIN observed o USING(model_version,feature_cutoff)""",
 args={"baseline": release["baseline_orders_90d"],"sd":release["baseline_sd_orders_90d"],"f1":release["f1"],"ap":release["pr_auc"]})
summary_table = f"{CAT}.retail_gold.model_monitoring"
summary_pin = table_pin(spark, summary_table)
summary_source = f"{summary_table} VERSION AS OF {summary_pin['version']}"
scored_rows = verified_summary_count(
    spark.sql(f"SELECT scoring_run_id, model_version, model_run_id, feature_cutoff, scored_customers FROM {summary_source} LIMIT 2").collect(),
    RUN_ID, release["churn_model"], as_of, expected_rows,
)
# Daily feature-cutoff metrics survive a model change. Delayed labels can
# subsequently update an earlier cohort without overwriting its original scores.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.model_monitor_history
 USING DELTA AS SELECT model_version,model_run_id,feature_cutoff,scored_at,scored_customers,source_age_days,
 mean_churn_probability,orders_mean_shift_sd,held_out_f1,held_out_pr_auc,matured_sample_size,matured_f1,
 CAST(NULL AS STRING) AS fallback_reason FROM {summary_source} WHERE false""")
spark.sql(f"""MERGE INTO {ML}.model_monitor_history t USING
 (SELECT model_version,model_run_id,feature_cutoff,scored_at,scored_customers,source_age_days,
         mean_churn_probability,orders_mean_shift_sd,held_out_f1,held_out_pr_auc,
         matured_sample_size,matured_f1,CAST(:reason AS STRING) AS fallback_reason
  FROM {summary_source}) s
 ON t.model_version=s.model_version AND t.feature_cutoff=s.feature_cutoff
 WHEN NOT MATCHED THEN INSERT (
  model_version,model_run_id,feature_cutoff,scored_at,scored_customers,source_age_days,
  mean_churn_probability,orders_mean_shift_sd,held_out_f1,held_out_pr_auc,
  matured_sample_size,matured_f1,fallback_reason
 ) VALUES (
  s.model_version,s.model_run_id,s.feature_cutoff,s.scored_at,s.scored_customers,s.source_age_days,
  s.mean_churn_probability,s.orders_mean_shift_sd,s.held_out_f1,s.held_out_pr_auc,
  s.matured_sample_size,s.matured_f1,s.fallback_reason
 )""",args={"reason":fallback_reason})
spark.sql(f"""MERGE INTO {ML}.model_monitor_history h USING (
 SELECT model_version,feature_cutoff,count(actual) AS n,
 2.0*count_if(actual=1 AND predicted=1)/nullif(sum(actual)+sum(if(actual IS NOT NULL,predicted,0)),0) AS f1
 FROM {ML}.churn_monitor_sample GROUP BY model_version,feature_cutoff) s
 ON h.model_version=s.model_version AND h.feature_cutoff=s.feature_cutoff
 WHEN MATCHED AND (h.matured_sample_size<>s.n OR NOT(h.matured_f1 <=> s.f1))
 THEN UPDATE SET matured_sample_size=s.n,matured_f1=s.f1""")
# The distribution table retains measurements by actual published generation,
# independently of eventual corrections to the customer outcome sample.
profile = spark.sql(f"""SELECT scoring_run_id,model_version,model_run_id,feature_cutoff,
 datediff(current_date(),feature_cutoff) AS source_age_days,
 datediff(current_date(),:release_date) AS release_age_days, CAST(:reason AS STRING) AS fallback_reason,
 percentile_approx(orders_90d,array(.1,.5,.9)) AS orders_90d_p10_p50_p90,
 percentile_approx(orders_30d,array(.1,.5,.9)) AS orders_30d_p10_p50_p90,
 percentile_approx(active_days_90d,array(.1,.5,.9)) AS active_days_p10_p50_p90,
 percentile_approx(recency_days,array(.1,.5,.9)) AS recency_days_p10_p50_p90,
 IF(count(tenure_days)=0,NULL,percentile_approx(tenure_days,array(.1,.5,.9))) AS tenure_days_p10_p50_p90
 FROM {score_source} GROUP BY scoring_run_id,model_version,model_run_id,feature_cutoff""",
 args={"reason":fallback_reason,"release_date":release_date})
# Repeating the write after a lost acknowledgement preserves the first profile.
profile.createOrReplaceTempView("ml_scoring_profile")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.scoring_feature_profiles
 USING DELTA AS SELECT * FROM ml_scoring_profile WHERE false""")
if "tenure_days_p10_p50_p90" not in spark.table(f"{ML}.scoring_feature_profiles").columns:
    spark.sql(f"ALTER TABLE {ML}.scoring_feature_profiles ADD COLUMNS (tenure_days_p10_p50_p90 ARRAY<BIGINT>)")
spark.sql(f"""MERGE INTO {ML}.scoring_feature_profiles t USING ml_scoring_profile s
 ON t.scoring_run_id=s.scoring_run_id
 WHEN NOT MATCHED THEN INSERT *""")
if (table_pin(spark, active_table) != active_pin or table_pin(spark, summary_table) != summary_pin
        or published_input() != (curation_version, publication_id)):
    raise RuntimeError("Scoring or curation generation changed before completion")
spark.sql(f"""INSERT INTO {OPS}.pipeline_runs VALUES (:id,'04_ml_training','ml','SUCCEEDED',:rows,
 :started,current_timestamp(),:duration,'weekly-temporal-v2','free-edition',CAST(:reason AS STRING))""",
 args={"id":RUN_ID,"reason":fallback_reason,"rows":scored_rows,"started":started,"duration":(datetime.now(timezone.utc)-started).total_seconds()})
