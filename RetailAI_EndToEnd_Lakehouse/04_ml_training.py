# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 04 · Machine Learning + MLflow — Free Edition E2E v4.0
# MAGIC Classifies synthetic snapshot churn labels and trains demonstration segmentation and anomaly models with preprocessing packaged inside each sklearn Pipeline. The notebook uses a per-user MLflow experiment by default, avoiding a dependency on shared workspace folders. The demand output is a deterministic 90-day daily-average baseline; it is not presented as a calibrated forecasting model.

# COMMAND ----------

# DBTITLE 1,ML Setup
import re
try:
    _default_catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
except Exception:
    _default_catalog = "workspace"
dbutils.widgets.text("catalog", _default_catalog, "Target catalog")
CAT = dbutils.widgets.get("catalog").strip() or _default_catalog
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CAT):
    raise ValueError("Catalog must contain only letters, numbers, and underscores and cannot start with a number.")
PROJECT_VERSION = "4.0-free-edition-e2e-2026-09-21"

import os
import uuid, mlflow, mlflow.sklearn
import numpy as np
import pandas as pd
from datetime import datetime, timezone
from sklearn.ensemble import RandomForestClassifier, IsolationForest
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, roc_auc_score, silhouette_score
from pyspark.sql.functions import lit, udf
from pyspark.sql.types import StringType

# Enable Arrow optimization for efficient Spark-to-pandas conversion
try:
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
except Exception:
    pass
spark.conf.set("spark.sql.session.timeZone", "UTC")

RUN_ID = str(uuid.uuid4())[:8]
_ml_start = datetime.now(timezone.utc).replace(tzinfo=None)
NOW = _ml_start
try:
    _current_user = spark.sql("SELECT current_user() AS u").first()["u"]
except Exception:
    _current_user = "retail-ai-user"
_default_experiment = f"/Users/{_current_user}/retail-ai-free-edition"
dbutils.widgets.text("mlflow_experiment", _default_experiment, "MLflow experiment")
MLFLOW_EXPERIMENT = dbutils.widgets.get("mlflow_experiment").strip() or _default_experiment
# Use workspace SDK uploads for Unity Catalog artifacts on serverless.
os.environ["MLFLOW_USE_DATABRICKS_SDK_MODEL_ARTIFACTS_REPO_FOR_UC"] = "True"
mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(MLFLOW_EXPERIMENT)

def log_sklearn_model(model, model_name, input_example):
    try:
        return mlflow.sklearn.log_model(model, name=model_name, input_example=input_example)
    except TypeError:
        return mlflow.sklearn.log_model(model, artifact_path=model_name, input_example=input_example)
def positive_class_probability(fitted_pipeline, X):
    probs = fitted_pipeline.predict_proba(X)
    classes = list(fitted_pipeline.named_steps["model"].classes_)
    if 1 in classes: return probs[:, classes.index(1)]
    return np.ones(len(X)) if classes == [1] else np.zeros(len(X))

print(f"Catalog={CAT} | Run={RUN_ID} | MLflow={mlflow.__version__}")

# COMMAND ----------

# DBTITLE 1,Snapshot Churn Features and Evaluation Splits
_sql = f"""
SELECT c.customer_id,
       COALESCE(c.tenure_days,0) as tenure_days,
       COALESCE(c.total_orders,0) as total_orders,
       COALESCE(c.total_revenue,0.0) as total_revenue,
       COALESCE(c.avg_order_value,0.0) as avg_order_value,
       COALESCE(c.days_since_last_order,365) as days_since_last_order,
       COALESCE(c.loyalty_points,0) as loyalty_points,
       CASE WHEN c.customer_segment='Premium' THEN 3 WHEN c.customer_segment='VIP' THEN 4
            WHEN c.customer_segment='Standard' THEN 2 ELSE 1 END as segment_score,
       CASE WHEN dc.status='Churned' THEN 1
            WHEN dc.status='Inactive' AND c.days_since_last_order>500 THEN 1 ELSE 0 END as churn_label
FROM {CAT}.retail_gold.customer_360 c
JOIN {CAT}.retail_silver.dim_customers dc ON c.customer_id=dc.customer_id
"""
pdf = spark.sql(_sql).toPandas()
if pdf["customer_id"].isna().any() or pdf["customer_id"].duplicated().any():
    raise ValueError("Churn evaluation requires one non-null row per customer.")
pdf = pdf.fillna(0)
print(f"Features: {len(pdf)} rows | snapshot churn label rate: {pdf['churn_label'].mean():.2%}")

# Recency is part of the label definition. Keep it out of the churn feature set.
FEAT = ["tenure_days","total_orders","total_revenue","avg_order_value","loyalty_points","segment_score"]

def split_snapshot_customers(customers):
    """Split unique customers into disjoint, stratified train, validation and test sets."""
    ordered = customers.sort_values("customer_id").reset_index(drop=True)
    labels = ordered["churn_label"]
    counts = labels.value_counts()
    if set(counts.index) != {0, 1} or counts.min() < 5:
        raise ValueError("Snapshot churn evaluation requires at least five customers per binary label.")
    train, held_out = train_test_split(
        ordered, test_size=0.4, random_state=42, stratify=labels,
    )
    validation, test = train_test_split(
        held_out, test_size=0.5, random_state=42, stratify=held_out["churn_label"],
    )
    return train, validation, test

# Features and labels describe the same snapshot. This holdout evaluates
# classification of synthetic labels, not prediction of future churn.
train, validation, test = split_snapshot_customers(pdf)
print(f"Snapshot evaluation: train={len(train)}, validation={len(validation)}, test={len(test)}")

# COMMAND ----------

# DBTITLE 1,Churn Model Comparison
# MODEL COMPARISON: Logistic Regression, Random Forest, Gradient Boosting
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.metrics import precision_score, recall_score, f1_score, average_precision_score

models_to_compare = [
    ("Logistic Regression", Pipeline([("scale", StandardScaler()), ("model", LogisticRegression(max_iter=500, random_state=42, class_weight="balanced"))])),
    ("Random Forest", Pipeline([("model", RandomForestClassifier(n_estimators=150, max_depth=8, min_samples_leaf=5, random_state=42, class_weight="balanced", n_jobs=-1))])),  # No scaling for tree-based
    ("Gradient Boosting", Pipeline([("model", GradientBoostingClassifier(n_estimators=100, max_depth=5, learning_rate=0.1, random_state=42))]))
]

def churn_metrics(model, sample):
    features = sample[FEAT]
    labels = sample["churn_label"]
    probabilities = positive_class_probability(model, features)
    predictions = model.predict(features)
    return {
        "accuracy": accuracy_score(labels, predictions),
        "roc_auc": roc_auc_score(labels, probabilities),
        "pr_auc": average_precision_score(labels, probabilities),
        "precision": precision_score(labels, predictions, zero_division=0),
        "recall": recall_score(labels, predictions, zero_division=0),
        "f1": f1_score(labels, predictions, zero_division=0),
    }


best_model, best_name, best_f1 = None, None, -1.0
for model_name, pipeline in models_to_compare:
    with mlflow.start_run(run_name=f"churn_{model_name.replace(' ','_').lower()}_validation"):
        pipeline.fit(train[FEAT], train["churn_label"])
        scores = churn_metrics(pipeline, validation)
        mlflow.log_params({
            "model_type": model_name, "evaluation_scope": "synthetic_snapshot",
            "feature_count": len(FEAT), "train_size": len(train), "validation_size": len(validation),
        })
        mlflow.log_metrics({f"validation_{name}": value for name, value in scores.items()})
        print(f"{model_name}: validation F1={scores['f1']:.4f} | PR-AUC={scores['pr_auc']:.4f}")
        if scores["f1"] > best_f1:
            best_model, best_name, best_f1 = pipeline, model_name, scores["f1"]

# Evaluate the selected model once using customers held out of selection and fitting.
development = pd.concat([train, validation])
churn_pipeline = best_model
with mlflow.start_run(run_name="churn_snapshot_selected_model"):
    churn_pipeline.fit(development[FEAT], development["churn_label"])
    test_scores = churn_metrics(churn_pipeline, test)
    mlflow.log_params({
        "model_type": best_name, "evaluation_scope": "synthetic_snapshot",
        "feature_count": len(FEAT), "fit_size": len(development), "test_size": len(test),
    })
    mlflow.log_metrics({f"test_{name}": value for name, value in test_scores.items()})
    best_model_uri = log_sklearn_model(
        churn_pipeline, "churn_pipeline", development[FEAT].head(3)
    ).model_uri
print(f"Selected {best_name} (validation F1={best_f1:.4f}); held-out snapshot F1={test_scores['f1']:.4f}")

# COMMAND ----------

# DBTITLE 1,Customer Segmentation (K-selection)
# K-SELECTION: Test k=2 through k=6, select best based on silhouette score
SEG_FEAT = ["total_revenue","total_orders","days_since_last_order","loyalty_points"]
scaler = StandardScaler()
seg_X_scaled = scaler.fit_transform(pdf[SEG_FEAT])

k_results = []
for k in range(2, 7):
    with mlflow.start_run(run_name=f"segmentation_kmeans_k{k}_v4"):
        km = KMeans(n_clusters=k, random_state=42, n_init=20)
        clusters = km.fit_predict(seg_X_scaled)
        sil = silhouette_score(seg_X_scaled, clusters) if len(pdf) > k else 0.0
        mlflow.log_params({"n_clusters": k, "n_init": 20})
        mlflow.log_metrics({"inertia": round(km.inertia_, 2), "silhouette": round(float(sil), 4)})
        k_results.append({"k": k, "silhouette": sil, "inertia": km.inertia_, "model": km})
        print(f"k={k}: silhouette={sil:.4f}, inertia={km.inertia_:.2f}")

# Select best k based on silhouette score
best_k_result = max(k_results, key=lambda x: x["silhouette"])
best_k = best_k_result["k"]
print(f"\n✓ Best k selected: {best_k} (silhouette={best_k_result['silhouette']:.4f})")

# Train final model with best k
segmentation_pipeline = Pipeline([
    ("scale", StandardScaler()),
    ("model", KMeans(n_clusters=best_k, random_state=42, n_init=20))
])
with mlflow.start_run(run_name=f"segmentation_kmeans_final_k{best_k}_v4"):
    pdf["cluster"] = segmentation_pipeline.fit_predict(pdf[SEG_FEAT])
    seg_X = segmentation_pipeline.named_steps["scale"].transform(pdf[SEG_FEAT])
    km = segmentation_pipeline.named_steps["model"]
    sil = silhouette_score(seg_X, pdf["cluster"]) if len(pdf) > best_k else 0.0
    mlflow.log_params({"n_clusters": best_k, "n_init": 20, "selected_by": "max_silhouette"})
    mlflow.log_metrics({"inertia": round(km.inertia_, 2), "silhouette": round(float(sil), 4)})
    segmentation_model_uri = log_sklearn_model(
        segmentation_pipeline, "segmentation_pipeline", pdf[SEG_FEAT].head(3)
    ).model_uri
    print(f"Final segmentation: k={best_k}, inertia={km.inertia_:.2f}, silhouette={sil:.4f}")

# Assign business labels dynamically based on best_k
profile = (pdf.groupby("cluster")
             .agg(total_revenue=("total_revenue","mean"), total_orders=("total_orders","mean"),
                  recency=("days_since_last_order","mean")))
profile["value_score"] = profile["total_revenue"] + profile["total_orders"]*50 - profile["recency"]*2
ordered_clusters = profile.sort_values("value_score").index.tolist()

# Dynamic label assignment based on k
if best_k == 2:
    label_order = ["Low Value", "High Value"]
elif best_k == 3:
    label_order = ["Low Value", "Medium Value", "High Value"]
elif best_k == 4:
    label_order = ["Low Value", "Developing", "High Value", "Champions"]
elif best_k == 5:
    label_order = ["Low Value", "Developing", "Medium Value", "High Value", "Champions"]
else:  # k=6
    label_order = ["Low Value", "Emerging", "Developing", "Growing", "High Value", "Champions"]

SEG = {cluster: label_order[i] for i, cluster in enumerate(ordered_clusters)}
print(f"Cluster labels (k={best_k}):", SEG)

# COMMAND ----------

anomaly_pipeline = Pipeline([
    ("scale", StandardScaler()),
    ("model", IsolationForest(contamination=0.05, random_state=42, n_estimators=150, n_jobs=-1))
])
with mlflow.start_run(run_name="anomaly_iforest_v3_2"):
    anomaly_pipeline.fit(pdf[FEAT])
    pdf["is_anomaly"] = (anomaly_pipeline.predict(pdf[FEAT])==-1).astype(int)
    pdf["anomaly_score_raw"] = -anomaly_pipeline.decision_function(pdf[FEAT])
    n = int(pdf["is_anomaly"].sum())
    mlflow.log_metrics({"anomaly_count":n,"anomaly_rate_pct":round(n/len(pdf)*100,2)})
    log_sklearn_model(anomaly_pipeline, "anomaly_pipeline", pdf[FEAT].head(3))
    print(f"Anomalies: {n}")

# COMMAND ----------

pdf["churn_probability"] = positive_class_probability(churn_pipeline, pdf[FEAT])
pdf["churn_predicted"] = (pdf["churn_probability"]>=0.5).astype(int)
(spark.createDataFrame(pdf[["customer_id","churn_probability","churn_predicted","churn_label","cluster","anomaly_score_raw","is_anomaly"]]
                       .rename(columns={"churn_label":"actual_churn"}))
 .withColumn("model_version",lit("v3.2")).withColumn("scored_at",lit(NOW).cast("timestamp"))
 .write.format("delta").mode("overwrite").option("overwriteSchema","true")
 .saveAsTable(f"{CAT}.retail_ml.churn_predictions"))
print(f"churn_predictions: {spark.table(f'{CAT}.retail_ml.churn_predictions').count()}")

# COMMAND ----------

# DBTITLE 1,ML Segments
seg_udf = udf(lambda x: SEG.get(int(x),"Unknown"), StringType())
(spark.createDataFrame(pdf[["customer_id","cluster"]].rename(columns={"cluster":"segment_id"}))
 .withColumn("segment_label", seg_udf("segment_id"))
 .write.format("delta").mode("overwrite").option("overwriteSchema","true")
 .saveAsTable(f"{CAT}.retail_ml.customer_segments"))
print(f"customer_segments: {spark.table(f'{CAT}.retail_ml.customer_segments').count()}")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_ml.customer_segments IS 'KMeans customer segmentation: segment_id and label per customer'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_ml.churn_predictions IS 'Synthetic snapshot churn classification: probability, predicted label, source-derived label, cluster and anomaly flag per customer'")

# COMMAND ----------

# DBTITLE 1,Anomaly & Demand Baseline (not a calibrated forecast)
(spark.createDataFrame(pdf[["customer_id","anomaly_score_raw","is_anomaly"]])
 .write.format("delta").mode("overwrite").option("overwriteSchema","true")
 .saveAsTable(f"{CAT}.retail_ml.anomaly_scores"))

# Demand baseline (not a calibrated forecast): deterministic 90-day daily-average
# demand baseline per product. forecast_method '90d_calendar_daily_average_baseline'
# is the 90-day total units / 90 days, projected over 30 days.
spark.sql(f"""
CREATE OR REPLACE TABLE {CAT}.retail_ml.demand_forecast AS
WITH daily AS (
  SELECT i.product_id, o.order_date, SUM(i.quantity) AS daily_units
  FROM {CAT}.retail_silver.fact_order_items i JOIN {CAT}.retail_silver.fact_orders o ON i.order_id=o.order_id
  WHERE o.order_date >= date_sub(current_date(),89) AND o.order_status <> 'Cancelled'
  GROUP BY i.product_id, o.order_date
), stats AS (
  SELECT product_id, SUM(daily_units) AS units_90d, AVG(daily_units) AS avg_active_day_units,
         STDDEV_POP(daily_units) AS std_active_day_units, COUNT(DISTINCT order_date) AS active_days
  FROM daily GROUP BY product_id
)
SELECT p.product_id, 'next_30d_baseline' AS forecast_period,
       CAST(ROUND(COALESCE(s.units_90d,0)/90.0*30,0) AS BIGINT) AS predicted_units,
       CASE WHEN COALESCE(s.active_days,0)=0 THEN 0.0 ELSE ROUND(LEAST(0.95,
         COALESCE(s.active_days,0)/90.0 * (1.0/(1.0+COALESCE(s.std_active_day_units,0)/(COALESCE(s.avg_active_day_units,0)+1.0)))),3) END AS stability_score,
       '90d_calendar_daily_average_baseline' AS forecast_method, current_timestamp() AS generated_at
FROM {CAT}.retail_silver.dim_products p LEFT JOIN stats s ON p.product_id=s.product_id
""")
print(f"anomaly_scores: {spark.table(f'{CAT}.retail_ml.anomaly_scores').count()}, demand_baseline: {spark.table(f'{CAT}.retail_ml.demand_forecast').count()}")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_ml.anomaly_scores IS 'Isolation Forest anomaly scores: raw anomaly score and binary is_anomaly flag per customer'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_ml.demand_forecast IS 'Deterministic 90-day daily-average demand baseline per product with stability score; not a calibrated forecast'")

# COMMAND ----------

# DBTITLE 1,ML Pipeline Log & Registration
spark.sql(f"CREATE OR REPLACE TABLE {CAT}.retail_gold.anomaly_summary AS SELECT is_anomaly, COUNT(*) as count, round(AVG(churn_probability),4) as avg_churn FROM {CAT}.retail_ml.churn_predictions GROUP BY is_anomaly")
spark.sql(f"CREATE OR REPLACE TABLE {CAT}.retail_gold.anomaly_kpi AS SELECT current_date() as report_date, COUNT(*) as total_scored, SUM(is_anomaly) as anomaly_count, round(SUM(is_anomaly)*100.0/COUNT(*),2) as anomaly_rate_pct, round(AVG(churn_probability),4) as avg_churn_risk FROM {CAT}.retail_ml.churn_predictions")
# CRITICAL FIX: Base anomaly severity on anomaly_score (not churn_probability)
spark.sql(f"""
CREATE OR REPLACE TABLE {CAT}.retail_monitoring.anomaly_events AS
SELECT concat('ANM',cast(row_number() OVER (ORDER BY anomaly_score_raw DESC) as string)) as event_id,
       customer_id as entity_id, 'customer' as entity_type, 'customer_behavior' as anomaly_type,
       CASE WHEN anomaly_score_raw >= PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY anomaly_score_raw) OVER () THEN 'critical'
            WHEN anomaly_score_raw >= PERCENTILE_CONT(0.70) WITHIN GROUP (ORDER BY anomaly_score_raw) OVER () THEN 'high'
            ELSE 'medium' END as severity,
       anomaly_score_raw as anomaly_score, churn_probability, current_timestamp() as detected_at
FROM {CAT}.retail_ml.churn_predictions
WHERE is_anomaly=1
ORDER BY anomaly_score_raw DESC LIMIT 500
""")
scored_rows = spark.table(f"{CAT}.retail_ml.churn_predictions").count()

# Add governance comments for ML output tables
spark.sql(f"COMMENT ON TABLE {CAT}.retail_gold.anomaly_summary IS 'Anomaly summary: count and avg churn probability grouped by is_anomaly flag'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_gold.anomaly_kpi IS 'Anomaly KPI: total scored, anomaly count, rate, and avg churn risk'")
spark.sql(f"COMMENT ON TABLE {CAT}.retail_monitoring.anomaly_events IS 'Top 500 anomaly events by score with severity tier and churn probability'")

# Scoring and publishing have separate outcomes. Keep serving the last ready
# version while an earlier upload is pending, and give operators a visible status.
registry = mlflow.MlflowClient(registry_uri="databricks-uc")
registration_issues = []
for model_uri, model_name in (
    (best_model_uri, "churn_model"),
    (segmentation_model_uri, "segmentation_model"),
):
    full_name = f"{CAT}.retail_ml.{model_name}"
    try:
        versions = registry.search_model_versions(f"name = '{full_name}'")
        pending_versions = sorted(
            int(version.version) for version in versions
            if version.status == "PENDING_REGISTRATION"
        )
        if pending_versions:
            pending = ", ".join(map(str, pending_versions))
            registration_issues.append(f"{model_name}: pending versions {pending}, publish skipped")
            continue
        registered = mlflow.register_model(model_uri, full_name)
        print(f"Unity Catalog registration: {model_name} version {registered.version}, status {registered.status}")
        if registered.status != "READY":
            registration_issues.append(f"{model_name}: version {registered.version} is {registered.status}")
    except Exception as exc:
        registration_issues.append(f"{model_name}: publishing failed ({type(exc).__name__})")

registration_note = "; ".join(registration_issues)
if registration_note:
    print(f"Unity Catalog publishing requires attention: {registration_note}")

spark.sql(f"""
INSERT INTO {CAT}.retail_monitoring.pipeline_runs
VALUES ('{RUN_ID}','04_ml_training','ml','SUCCEEDED',{scored_rows},timestamp('{_ml_start}'),current_timestamp(),{round((datetime.now(timezone.utc).replace(tzinfo=None) - _ml_start).total_seconds(), 2)},'{PROJECT_VERSION}','free-edition',:registration_note)
""", args={"registration_note": registration_note})
print("ML complete.")
