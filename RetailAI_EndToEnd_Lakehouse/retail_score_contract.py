"""Public projections of one canonical Retail score snapshot."""

import re

def output_queries(scores):
    if not isinstance(scores, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}", scores):
        raise ValueError("Invalid score source identifier")
    return {
        "customer_segments": f"""SELECT customer_id,cluster AS segment_id,segment_label,
             segmentation_version,model_run_id,scored_at,scoring_run_id FROM {scores}""",
        "anomaly_scores": f"""SELECT customer_id,anomaly_score_raw,is_anomaly,model_run_id,
             scored_at,scoring_run_id FROM {scores}""",
        "anomaly_summary": f"""SELECT scoring_run_id,is_anomaly,count(*) AS count,
             avg(churn_probability) AS avg_churn FROM {scores} GROUP BY scoring_run_id,is_anomaly""",
        "anomaly_kpi": f"""SELECT scoring_run_id,TRY_CAST(max(scored_at) AS DATE) AS report_date,
             count(*) AS total_scored,sum(is_anomaly) AS anomaly_count,avg(is_anomaly)*100 AS anomaly_rate_pct,
             avg(churn_probability) AS avg_churn_risk FROM {scores} GROUP BY scoring_run_id""",
        "anomaly_events": f"""SELECT concat('ANM-',customer_id) AS event_id,customer_id AS entity_id,
             'customer' AS entity_type,'customer_behavior' AS anomaly_type,
             CASE WHEN rank_pct>=.9 THEN 'critical' WHEN rank_pct>=.7 THEN 'high' ELSE 'medium' END AS severity,
             anomaly_score_raw AS anomaly_score,churn_probability,scored_at AS detected_at,scoring_run_id FROM (
             SELECT *,percent_rank() OVER(PARTITION BY scoring_run_id ORDER BY anomaly_score_raw) AS rank_pct
             FROM {scores} WHERE is_anomaly=1) ORDER BY anomaly_score_raw DESC,customer_id LIMIT 500""",
    }


def pin_score_views(spark, catalog):
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid score catalog")
    source = f"{catalog}.retail_ml.churn_predictions"
    history = spark.sql(f"DESCRIBE HISTORY {source} LIMIT 1").first()
    version = getattr(history, "version", None)
    if type(version) is not int or version < 0:
        raise ValueError("Missing or invalid Delta score version")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW pinned_churn_predictions AS SELECT * FROM {source} VERSION AS OF {version}")
    for name, query in output_queries("pinned_churn_predictions").items():
        spark.sql(f"CREATE OR REPLACE TEMP VIEW pinned_{name} AS {query}")
    return version


def publish_scores(stage, reconcile, commit):
    """The sole operation affecting public rows is the last Delta commit."""
    pin = stage()
    rows = reconcile(pin)
    commit(pin)
    return rows


def verified_summary_count(rows, run_id, model, cutoff, expected_rows):
    """Only one summary from this exact scoring generation can certify success."""
    if len(rows) != 1:
        raise RuntimeError("Expected exactly one scoring summary")
    row = rows[0]
    if (row.scoring_run_id != run_id or row.model_version != model["version"]
            or row.model_run_id != model["run_id"] or row.feature_cutoff != cutoff
            or type(row.scored_customers) is not int or row.scored_customers <= 0
            or row.scored_customers != expected_rows):
        raise RuntimeError("Scoring summary does not match the published generation")
    return row.scored_customers
