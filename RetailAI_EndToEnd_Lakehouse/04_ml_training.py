# Databricks notebook source
# MAGIC %md
# MAGIC # Retail model release and daily inference
# MAGIC The synthetic churn target is no order placed in the following 30 days. Training, validation and test cutoffs are 30 days apart. The weekly release records verified registry versions and the original runs. Daily scoring reloads this release.

# COMMAND ----------

import json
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
from sklearn.metrics import average_precision_score, f1_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from mlflow.exceptions import MlflowException

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0])
CAT = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Invalid catalog")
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
started = datetime.now(timezone.utc)
RUN_ID = uuid.uuid4().hex
sample_limit = 4000

def features(cutoff, labelled=False):
    """Reconstruct order placement as known by the cutoff. Exclude later status/refund changes."""
    future_label = """
      , CAST(COUNT_IF(d > :cutoff AND d <= date_add(:cutoff,30)) = 0 AS INT) AS churn_label
    """ if labelled else ""
    return spark.sql(f"""
      WITH orders AS (
        SELECT customer_id, to_date(order_date) AS d FROM {CAT}.retail_silver.fact_orders
        WHERE order_date BETWEEN date_sub(:cutoff,89) AND date_add(:cutoff,:lookahead)
      ), customers AS (
        SELECT DISTINCT customer_id FROM {CAT}.retail_silver.dim_customers
        WHERE to_date(registration_date) <= :cutoff
      )
      SELECT c.customer_id, COUNT_IF(d <= :cutoff) AS orders_90d,
        COUNT(DISTINCT IF(d <= :cutoff,d,NULL)) AS active_days_90d,
        COALESCE(datediff(:cutoff, MAX(IF(d <= :cutoff,d,NULL))),90) AS recency_days,
        COUNT_IF(d BETWEEN date_sub(:cutoff,29) AND :cutoff) AS orders_30d {future_label}
      FROM customers c LEFT JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.customer_id
    """, args={"cutoff": cutoff, "lookahead": 30 if labelled else 0})

def sample(cutoff):
    return (features(cutoff, labelled=True).orderBy(F.xxhash64("customer_id"), "customer_id")
            .limit(sample_limit).toPandas())

def churn_metrics(model, frame):
    probs = model.predict_proba(frame[FEAT])[:, 1]
    return {"f1": float(f1_score(frame.churn_label, probs >= .5, zero_division=0)),
            "pr_auc": float(average_precision_score(frame.churn_label, probs))}

def validate_candidate(candidate, prevalence, incumbent=None):
    """Use the same untouched cutoff for the prevalence baseline and active model."""
    if not all(math.isfinite(x) for x in (*candidate.values(), prevalence)):
        raise ValueError("Nonfinite held-out metrics")
    if candidate["pr_auc"] <= prevalence or candidate["f1"] <= 0:
        raise ValueError("Candidate failed the held-out prevalence/positive detection gate")
    if incumbent and any(candidate[k] < incumbent[k] - .02 for k in ("pr_auc","f1")):
        raise ValueError("Candidate regressed more than 0.02 against the previous release")

def load_release(payload):
    return (mlflow.sklearn.load_model(payload["churn_model"]["uri"]),
            mlflow.sklearn.load_model(payload["segmentation_model"]["uri"]),
            mlflow.sklearn.load_model(payload["anomaly_uri"]))

def verified_version(name, uri, example):
    full_name = f"{ML}.{name}"
    run_id = uri.split("/")[1]
    # UC can finish registration before the client receives its acknowledgement.
    # An interrupted release reuses the exact version for the original training run.
    try:
        existing = registry.search_model_versions(f"name = '{full_name}'")
    except MlflowException as exc:
        if exc.error_code != "RESOURCE_DOES_NOT_EXIST":
            raise
        existing = []
    matches = sorted((v for v in existing if v.run_id == run_id), key=lambda v: int(v.version))
    version = matches[0] if matches else mlflow.register_model(uri, full_name)
    if version.status != "READY":
        raise RuntimeError(f"{name} v{version.version} status {version.status}")
    model_uri = f"models:/{full_name}/{version.version}"
    model = mlflow.sklearn.load_model(model_uri)
    pred = model.predict(example)
    if len(pred) != len(example) or not np.isfinite(pred).all():
        raise ValueError(f"Invalid predictions from {model_uri}")
    return {"uri": model_uri, "version": str(version.version), "run_id": version.run_id}

def train_release(as_of, previous):
    train, validation, test = [sample(as_of - timedelta(days=offset)) for offset in (90, 60, 30)]
    if any(set(frame.churn_label.unique()) != {0, 1} for frame in (train, validation, test)):
        raise ValueError("Temporal evaluation requires both classes in each window")
    models_to_compare = [
        make_pipeline(StandardScaler(), LogisticRegression(class_weight="balanced", random_state=42)),
        RandomForestClassifier(n_estimators=75, max_depth=7, class_weight="balanced", random_state=42),
    ]
    candidates = []
    for model in models_to_compare:
        model.fit(train[FEAT], train.churn_label)
        candidates.append((churn_metrics(model, validation)["f1"], model))
    churn = max(candidates, key=lambda result: result[0])[1]
    development = pd.concat([train, validation], ignore_index=True)
    churn.fit(development[FEAT], development.churn_label)
    metrics = churn_metrics(churn, test)
    prevalence = float(test.churn_label.mean())
    incumbent_scores = None
    if previous is not None:
        incumbent = mlflow.sklearn.load_model(previous["churn_model"]["uri"])
        incumbent_scores = churn_metrics(incumbent, test)
    validate_candidate(metrics, prevalence, incumbent_scores)
    segment = make_pipeline(StandardScaler(), KMeans(n_clusters=3, random_state=42, n_init=10))
    segment.fit(development[FEAT])
    anomaly = make_pipeline(StandardScaler(), IsolationForest(contamination=.05, random_state=42))
    anomaly.fit(development[FEAT])
    example = test[FEAT].head(3)
    with mlflow.start_run(run_name="retail_temporal_release") as run:
        mlflow.log_params({"label": "no_order_next_30d", "as_of": str(as_of),
                           "train_cutoff": str(as_of-timedelta(days=90)),
                           "validation_cutoff": str(as_of-timedelta(days=60)),
                           "test_cutoff": str(as_of-timedelta(days=30))})
        mlflow.log_metrics({"test_"+k: v for k,v in metrics.items()})
        mlflow.log_metric("test_prevalence_baseline_pr_auc", prevalence)
        if incumbent_scores:
            mlflow.log_metrics({"incumbent_test_"+k:v for k,v in incumbent_scores.items()})
        for path, model in [("churn_pipeline", churn), ("segmentation_pipeline", segment), ("anomaly_pipeline", anomaly)]:
            mlflow.sklearn.log_model(model, artifact_path=path, input_example=example)
        run_id = run.info.run_id
        centres = development.assign(cluster=segment.predict(development[FEAT])).groupby("cluster").orders_90d.mean()
        metadata = {
            "training_data_through": str(as_of), "test_prevalence": prevalence,
            "incumbent_test_metrics": incumbent_scores, "labels": {str(cluster): label for cluster, label in zip(centres.sort_values().index, ["Low frequency","Medium frequency","High frequency"])},
            "baseline_orders_90d": float(development.orders_90d.mean()),
            "baseline_sd_orders_90d": float(development.orders_90d.std()), **metrics,
            "example": example.to_dict(orient="records"),
        }
        mlflow.set_tags({"release_metadata":json.dumps(metadata),"release_key":release_key})
    return run_id

def publish_release(run_id):
    metadata = json.loads(registry.get_run(run_id).data.tags["release_metadata"])
    example = pd.DataFrame(metadata.pop("example"), columns=FEAT)
    result = dict(metadata)
    for name,path in [("churn_model","churn_pipeline"),("segmentation_model","segmentation_pipeline")]:
        uri = f"runs:/{run_id}/{path}"
        reference = verified_version(name, uri, example)
        expected = mlflow.sklearn.load_model(uri)
        persisted = mlflow.sklearn.load_model(reference["uri"])
        np.testing.assert_array_equal(expected.predict(example), persisted.predict(example))
        result[name] = reference
    result["anomaly_uri"] = f"runs:/{run_id}/anomaly_pipeline"
    if not np.isfinite(mlflow.sklearn.load_model(result["anomaly_uri"]).predict(example)).all():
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
           max(IF(days>=180,last_day,NULL)) AS train_through FROM spans
""").first()
as_of = bounds.score_through
if as_of is None:
    raise ValueError("No uninterrupted 90-day interval for scoring")
week = started.date() - timedelta(days=started.weekday())
release_rows = spark.sql(f"""SELECT release_week,payload FROM {ML}.verified_releases
  WHERE release_week<=:week ORDER BY release_week DESC LIMIT 2""", args={"week":week}).collect()
current = next((json.loads(r.payload) for r in release_rows if r.release_week==week),None)
previous = next((json.loads(r.payload) for r in release_rows if r.release_week<week),None)

def get_or_train():
    if current is not None:
        return current
    if bounds.train_through is None:
        raise ValueError("No uninterrupted 180-day interval for temporal training")
    experiment = registry.get_experiment_by_name(dbutils.widgets.get("mlflow_experiment"))
    trained = registry.search_runs([experiment.experiment_id],
        filter_string=f"tags.release_key = '{release_key}' AND attributes.status = 'FINISHED'",
        max_results=1, order_by=["attributes.start_time DESC"])
    run_id = trained[0].info.run_id if trained else train_release(bounds.train_through, previous)
    candidate = publish_release(run_id)
    spark.sql(f"""MERGE INTO {ML}.verified_releases t USING
        (SELECT :week AS release_week, :payload AS payload) s ON t.release_week=s.release_week
        WHEN NOT MATCHED THEN INSERT (release_week,payload,published_at) VALUES(s.release_week,s.payload,current_timestamp())""",
        args={"week": week, "payload": json.dumps(candidate)})
    row = spark.sql(f"SELECT payload FROM {ML}.verified_releases WHERE release_week=:week",args={"week":week}).first()
    return json.loads(row.payload)

def select_release(select_current, previous, loader):
    try:
        payload = select_current()
        return payload, loader(payload), None
    except Exception as exc:
        if previous is None:
            raise
        # The fallback must load all three original artifacts. Its provenance is
        # written to today's rows and the failed candidate is never marked active.
        return previous, loader(previous), type(exc).__name__

release_key = f"temporal-v2-{CAT}-{week.isoformat()}-{bounds.train_through}"
release, (churn, segment, anomaly), fallback_reason = select_release(get_or_train, previous, load_release)
def score_batches(frames):
    for frame in frames:
        for start in range(0, len(frame), 512):
            part = frame.iloc[start:start+512]
            values = part[FEAT]
            probs = churn.predict_proba(values)[:,1]
            clusters = segment.predict(values)
            yield pd.DataFrame({"customer_id":part.customer_id.to_numpy(), "churn_probability":probs,
                                "churn_predicted":(probs>=.5).astype(int), "cluster":clusters,
                                "anomaly_score_raw":-anomaly.decision_function(values),
                                "is_anomaly":(anomaly.predict(values)==-1).astype(int),
                                "orders_90d":part.orders_90d.to_numpy()})

schema = "customer_id string, churn_probability double, churn_predicted int, cluster int, anomaly_score_raw double, is_anomaly int, orders_90d long"
predictions = (features(as_of).mapInPandas(score_batches, schema)
               .withColumn("model_version", F.lit(release["churn_model"]["version"]))
               .withColumn("model_run_id", F.lit(release["churn_model"]["run_id"]))
               .withColumn("segmentation_version", F.lit(release["segmentation_model"]["version"]))
               .withColumn("feature_cutoff", F.lit(as_of))
               .withColumn("actual_churn", F.lit(None).cast("int"))
               .withColumn("scored_at", F.current_timestamp()))
def replace(table, frame):
    frame.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(table)
replace(f"{ML}.churn_predictions", predictions)
scored = spark.table(f"{ML}.churn_predictions")
labels = F.create_map(*[F.lit(v) for k,label in release["labels"].items() for v in (int(k),label)])
replace(f"{ML}.customer_segments", scored.select("customer_id",F.col("cluster").alias("segment_id"),
        labels[F.col("cluster")].alias("segment_label"),"segmentation_version","model_run_id","scored_at"))
replace(f"{ML}.anomaly_scores", scored.select("customer_id","anomaly_score_raw","is_anomaly","model_run_id","scored_at"))
spark.sql(f"""CREATE OR REPLACE TABLE {CAT}.retail_gold.anomaly_summary AS
 SELECT is_anomaly,count(*) AS count,avg(churn_probability) AS avg_churn FROM {ML}.churn_predictions GROUP BY is_anomaly""")
spark.sql(f"""CREATE OR REPLACE TABLE {CAT}.retail_gold.anomaly_kpi AS SELECT current_date() AS report_date,
 count(*) AS total_scored,sum(is_anomaly) AS anomaly_count,avg(is_anomaly)*100 AS anomaly_rate_pct,
 avg(churn_probability) AS avg_churn_risk FROM {ML}.churn_predictions""")
spark.sql(f"""CREATE OR REPLACE TABLE {OPS}.anomaly_events AS
 SELECT concat('ANM-',customer_id) AS event_id,customer_id AS entity_id,'customer' AS entity_type,
 'customer_behavior' AS anomaly_type, CASE WHEN rank_pct>=.9 THEN 'critical' WHEN rank_pct>=.7 THEN 'high' ELSE 'medium' END AS severity,
 anomaly_score_raw AS anomaly_score,churn_probability,scored_at AS detected_at
 FROM (SELECT *,percent_rank() OVER(ORDER BY anomaly_score_raw) AS rank_pct FROM {ML}.churn_predictions WHERE is_anomaly=1)
 ORDER BY anomaly_score_raw DESC,customer_id LIMIT 500""")

# COMMAND ----------

# Seasonal demand_forecast baseline, not a calibrated forecast. Explicit zero-sale
# days participate in each weekday mean and each of three 7-day backtest windows.
spark.sql(f"""CREATE OR REPLACE TABLE {ML}.demand_forecast AS
 WITH dates AS (SELECT explode(sequence(date_sub(:as_of,76),date_add(:as_of,30))) AS d),
 sales AS (SELECT i.product_id,o.order_date AS d,sum(i.quantity) AS units FROM {CAT}.retail_silver.fact_order_items i
 JOIN {CAT}.retail_silver.fact_orders o USING(order_id) WHERE o.order_date BETWEEN date_sub(:as_of,76) AND :as_of
 AND o.order_status <> 'Cancelled' GROUP BY i.product_id,o.order_date),
 panel AS (SELECT p.product_id,d.d,coalesce(s.units,0) AS units FROM {CAT}.retail_silver.dim_products p
 CROSS JOIN dates d LEFT JOIN sales s ON s.product_id=p.product_id AND s.d=d.d),
 origins AS (SELECT explode(array(:as_of,date_sub(:as_of,7),date_sub(:as_of,14),date_sub(:as_of,21))) AS origin),
 weekday_mean AS (SELECT product_id,origin,dayofweek(d) AS weekday,avg(units) AS seasonal,
 max_by(units,d) AS last_week, avg(avg(units)) OVER(PARTITION BY product_id,origin) AS flat
 FROM panel CROSS JOIN origins WHERE d BETWEEN date_sub(origin,55) AND origin GROUP BY product_id,origin,dayofweek(d)),
 daily AS (SELECT p.*,w.origin,w.seasonal,w.last_week,w.flat FROM panel p JOIN weekday_mean w
 ON w.product_id=p.product_id AND w.weekday=dayofweek(p.d) AND p.d>w.origin
 AND p.d<=date_add(w.origin,IF(w.origin=:as_of,30,7))),
 errors AS (SELECT product_id,
 avg(IF(origin<:as_of,abs(seasonal-units),NULL)) AS seasonal_mae,
 avg(IF(origin<:as_of,abs(flat-units),NULL)) AS flat_mae,
 avg(IF(origin<:as_of,abs(last_week-units),NULL)) AS last_week_mae,
 count_if(origin<:as_of) AS backtest_days,sum(IF(origin=:as_of,seasonal,0)) AS seasonal_units,
 sum(IF(origin=:as_of,flat,0)) AS flat_units,sum(IF(origin=:as_of,last_week,0)) AS last_week_units
 FROM daily GROUP BY product_id)
 SELECT product_id,'next_30d' AS forecast_period,
 CAST(round(CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN flat_units
 WHEN seasonal_mae<=last_week_mae THEN seasonal_units ELSE last_week_units END) AS BIGINT) AS predicted_units,
 least(seasonal_mae,flat_mae,last_week_mae) AS backtest_mae,backtest_days,
 CASE WHEN flat_mae<=least(seasonal_mae,last_week_mae) THEN '8_week_mean'
 WHEN seasonal_mae<=last_week_mae THEN '8_week_weekday_mean' ELSE 'last_week_repeat' END AS forecast_method,
 seasonal_mae,flat_mae,last_week_mae,current_timestamp() AS generated_at FROM errors""",args={"as_of":as_of})

# Keep a deterministic, bounded sample per scoring date for delayed observation.
# Do not assign a label until 30 subsequent calendar days are observable.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.churn_monitor_sample (
 feature_cutoff DATE, model_version STRING, customer_id STRING,
 predicted INT, actual INT, observed_through DATE) USING DELTA""")
spark.sql(f"""MERGE INTO {ML}.churn_monitor_sample t USING (
 SELECT feature_cutoff,model_version,customer_id,churn_predicted AS predicted
 FROM {ML}.churn_predictions ORDER BY xxhash64(customer_id),customer_id LIMIT 1000) s
 ON t.feature_cutoff=s.feature_cutoff AND t.model_version=s.model_version AND t.customer_id=s.customer_id
 WHEN NOT MATCHED THEN INSERT (feature_cutoff,model_version,customer_id,predicted,actual,observed_through) VALUES(s.feature_cutoff,s.model_version,s.customer_id,s.predicted,NULL,NULL)""")
spark.sql(f"""MERGE INTO {ML}.churn_monitor_sample t USING (
 WITH cutoffs AS (SELECT DISTINCT feature_cutoff FROM {ML}.churn_monitor_sample
 WHERE date_add(feature_cutoff,30)<=current_date()), complete AS (
 SELECT c.feature_cutoff FROM cutoffs c JOIN {OPS}.ingestion_date_coverage d
 ON d.business_date>c.feature_cutoff AND d.business_date<=date_add(c.feature_cutoff,30)
 GROUP BY c.feature_cutoff HAVING count(DISTINCT d.business_date)=30)
 SELECT s.feature_cutoff,s.model_version,s.customer_id,
 IF(max(c.feature_cutoff) IS NULL,NULL,CAST(count(o.order_id)=0 AS INT)) AS actual
 FROM {ML}.churn_monitor_sample s LEFT JOIN complete c USING(feature_cutoff)
 LEFT JOIN {CAT}.retail_silver.fact_orders o
 ON c.feature_cutoff IS NOT NULL AND o.customer_id=s.customer_id AND o.order_date>s.feature_cutoff AND o.order_date<=date_add(s.feature_cutoff,30)
 GROUP BY s.feature_cutoff,s.model_version,s.customer_id) obs
 ON t.feature_cutoff=obs.feature_cutoff AND t.model_version=obs.model_version AND t.customer_id=obs.customer_id
 WHEN MATCHED AND NOT (t.actual <=> obs.actual) THEN UPDATE SET actual=obs.actual,observed_through=IF(obs.actual IS NULL,NULL,date_add(obs.feature_cutoff,30))""")
spark.sql(f"""CREATE OR REPLACE TABLE {CAT}.retail_gold.model_monitoring AS WITH current_metrics AS (SELECT
 model_version,model_run_id,max(feature_cutoff) AS feature_cutoff,max(scored_at) AS scored_at,count(*) AS scored_customers,
 datediff(current_date(),max(feature_cutoff)) AS source_age_days,avg(churn_probability) AS mean_churn_probability,
 (avg(orders_90d)-:baseline)/nullif(:sd,0) AS orders_mean_shift_sd,:f1 AS held_out_f1,:ap AS held_out_pr_auc
 FROM {ML}.churn_predictions GROUP BY model_version,model_run_id), observed AS (
 SELECT model_version,COUNT(*) AS matured_sample_size,
  2.0*COUNT_IF(actual=1 AND predicted=1)/
   nullif(SUM(actual)+SUM(predicted),0) AS matured_f1
 FROM {ML}.churn_monitor_sample WHERE actual IS NOT NULL GROUP BY model_version)
 SELECT c.*,coalesce(o.matured_sample_size,0) AS matured_sample_size,o.matured_f1
 FROM current_metrics c LEFT JOIN observed o USING(model_version)""",
 args={"baseline": release["baseline_orders_90d"],"sd":release["baseline_sd_orders_90d"],"f1":release["f1"],"ap":release["pr_auc"]})
# Daily feature-cutoff metrics survive a model change. Delayed labels can
# subsequently update an earlier cohort without overwriting its original scores.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ML}.model_monitor_history
 USING DELTA AS SELECT *,CAST(NULL AS STRING) AS fallback_reason FROM {CAT}.retail_gold.model_monitoring WHERE false""")
spark.sql(f"""MERGE INTO {ML}.model_monitor_history t USING
 (SELECT *,CAST(:reason AS STRING) AS fallback_reason FROM {CAT}.retail_gold.model_monitoring) s
 ON t.model_version=s.model_version AND t.feature_cutoff=s.feature_cutoff
 WHEN NOT MATCHED THEN INSERT *""",args={"reason":fallback_reason})
spark.sql(f"""MERGE INTO {ML}.model_monitor_history h USING (
 SELECT model_version,feature_cutoff,count(actual) AS n,
 2.0*count_if(actual=1 AND predicted=1)/nullif(sum(actual)+sum(if(actual IS NOT NULL,predicted,0)),0) AS f1
 FROM {ML}.churn_monitor_sample GROUP BY model_version,feature_cutoff) s
 ON h.model_version=s.model_version AND h.feature_cutoff=s.feature_cutoff
 WHEN MATCHED AND (h.matured_sample_size<>s.n OR NOT(h.matured_f1 <=> s.f1))
 THEN UPDATE SET matured_sample_size=s.n,matured_f1=s.f1""")
scored_rows = spark.table(f"{CAT}.retail_gold.model_monitoring").first().scored_customers
spark.sql(f"""INSERT INTO {OPS}.pipeline_runs VALUES (:id,'04_ml_training','ml','SUCCEEDED',:rows,
 :started,current_timestamp(),:duration,'weekly-temporal-v2','free-edition',CAST(:reason AS STRING))""",
 args={"id":RUN_ID,"reason":fallback_reason,"rows":scored_rows,"started":started,"duration":(datetime.now(timezone.utc)-started).total_seconds()})
