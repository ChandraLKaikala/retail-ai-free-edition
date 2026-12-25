"""Public projections of one canonical Retail score snapshot."""

import json
import math
import re

MAX_MODEL_RELEASE_BYTES = 2_000_000


def decode_model_release(payload):
    if not isinstance(payload, str) or len(payload.encode("utf-8")) > MAX_MODEL_RELEASE_BYTES:
        raise ValueError("Missing or oversized model release metadata")

    def unique(pairs):
        fields = {}
        for key, value in pairs:
            if key in fields:
                raise ValueError("Duplicate weekly release JSON key")
            fields[key] = value
        return fields

    value = json.loads(payload, object_pairs_hook=unique)
    json.dumps(value, allow_nan=False)
    if not isinstance(value, dict) or not value:
        raise ValueError("Malformed model release metadata")
    return value


def validate_scoring_metadata(payload):
    """Require every field consumed by segmentation and the post-write monitor."""
    labels = payload.get("labels")
    if (not isinstance(labels, dict) or set(labels) != {"0", "1", "2"}
            or not all(isinstance(label, str) for label in labels.values())
            or set(labels.values()) != {"Low frequency", "Medium frequency", "High frequency"}):
        raise ValueError("Invalid release segment labels")
    for field in ("f1", "pr_auc", "baseline_orders_90d", "baseline_sd_orders_90d"):
        value = payload.get(field)
        upper = 1 if field in ("f1", "pr_auc") else 2**63 - 1
        if type(value) not in (int, float) or not 0 <= value <= upper or not math.isfinite(value):
            raise ValueError("Invalid release monitoring metrics")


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


def score_table_id(spark, source):
    detail = spark.sql(f"DESCRIBE DETAIL {source}").first()
    identity = getattr(detail, "id", None)
    if (getattr(detail, "format", None) != "delta" or not isinstance(identity, str)
            or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", identity)
            or identity == "00000000-0000-0000-0000-000000000000"):
        raise RuntimeError("Missing or invalid physical score table identity.")
    return identity


def _verified_score_snapshot(spark, catalog):
    """Require one scored run for the current published Silver/Gold generation."""
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid score catalog")
    source = f"{catalog}.retail_ml.churn_predictions"
    physical_id = score_table_id(spark, source)
    history = spark.sql(f"DESCRIBE HISTORY {source} LIMIT 1").first()
    version = getattr(history, "version", None)
    if type(version) is not int or version < 0:
        raise ValueError("Missing or invalid Delta score version")
    from retail_publication import read_publication

    marker = f"{catalog}.retail_monitoring.curation_publication"
    publication = read_publication(spark, marker)
    if publication is None or publication.status != "PUBLISHED":
        raise RuntimeError("Scores require a completed Retail publication.")
    rows = spark.sql(f"""
        SELECT DISTINCT scoring_publication_id, scoring_run_id
        FROM {source} VERSION AS OF {version} LIMIT 2
    """).collect()
    if (len(rows) != 1 or rows[0].scoring_publication_id != publication.publication_id
            or not isinstance(rows[0].scoring_run_id, str) or not rows[0].scoring_run_id.strip()
            or read_publication(spark, marker) != publication):
        raise RuntimeError("Missing, mixed or outdated Retail score generation.")
    if score_table_id(spark, source) != physical_id:
        raise RuntimeError("Physical score table identity changed during verification.")
    return publication.publication_id, version, physical_id


def verified_score_identity(spark, catalog):
    publication, version, _ = _verified_score_snapshot(spark, catalog)
    return publication, version


def pin_score_views(spark, catalog, *, expected_publication=None):
    identity, version, physical_id = _verified_score_snapshot(spark, catalog)
    if expected_publication is not None and expected_publication != identity:
        raise RuntimeError("Retail publication changed before pinning scores.")
    source = f"{catalog}.retail_ml.churn_predictions"
    if score_table_id(spark, source) != physical_id:
        raise RuntimeError("Physical score table identity changed before pinning.")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW pinned_churn_predictions AS SELECT * FROM {source} VERSION AS OF {version}")
    if score_table_id(spark, source) != physical_id:
        spark.catalog.dropTempView("pinned_churn_predictions")
        raise RuntimeError("Physical score table identity changed while pinning.")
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


def monitoring_queries(catalog, *, require_nonfuture=True):
    """Return the exact deployed legacy SQL and its reviewed, tie-safe revision."""
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid score catalog")
    ML = f"{catalog}.retail_ml"
    previous = f"""SELECT s.scoring_run_id,s.model_version,s.source_age_days,
 TRY_CAST(get_json_object(r.payload,'$.pr_auc') AS DOUBLE) AS held_out_pr_auc,
 (s.recent_orders-TRY_CAST(get_json_object(r.payload,'$.baseline_orders_90d') AS DOUBLE))/
 nullif(TRY_CAST(get_json_object(r.payload,'$.baseline_sd_orders_90d') AS DOUBLE),0) AS orders_mean_shift_sd
 FROM (SELECT scoring_run_id,model_version,model_run_id,datediff(current_date(),max(feature_cutoff)) AS source_age_days,
 avg(orders_90d) AS recent_orders FROM {ML}.churn_predictions GROUP BY scoring_run_id,model_version,model_run_id) s
 LEFT JOIN (SELECT payload FROM {ML}.verified_releases QUALIFY row_number() OVER (
 PARTITION BY get_json_object(payload,'$.churn_model.run_id'),get_json_object(payload,'$.churn_model.version')
 ORDER BY published_at DESC)=1) r ON s.model_version=get_json_object(r.payload,'$.churn_model.version')
 AND s.model_run_id=get_json_object(r.payload,'$.churn_model.run_id')"""
    # Preserve the scored generation even when a release cannot certify
    # the held-out metrics. Only a unique newest receipt can supply them.
    current = previous.split(" LEFT JOIN (", 1)[0] + f""" LEFT JOIN (
   SELECT payload FROM (
     SELECT payload, published_at,
       dense_rank() OVER (PARTITION BY get_json_object(payload,'$.churn_model.run_id'),
         get_json_object(payload,'$.churn_model.version') ORDER BY published_at DESC) AS recency,
       count(*) OVER (PARTITION BY get_json_object(payload,'$.churn_model.run_id'),
         get_json_object(payload,'$.churn_model.version'), published_at) AS copies
     FROM {ML}.verified_releases
   ) WHERE recency = 1 AND copies = 1 AND published_at IS NOT NULL
 ) r ON s.model_version=get_json_object(r.payload,'$.churn_model.version')
 AND s.model_run_id=get_json_object(r.payload,'$.churn_model.run_id')"""
    if require_nonfuture:
        current = current.replace("AND published_at IS NOT NULL",
                                  "AND published_at <= current_timestamp()")
    return previous, current


def ensure_monitoring_view(spark, catalog):
    previous, current = monitoring_queries(catalog)
    _, previous_tie_safe = monitoring_queries(catalog, require_nonfuture=False)
    view = f"{catalog}.retail_gold.active_model_monitoring"
    if not spark.catalog.tableExists(view):
        spark.sql(f"CREATE VIEW IF NOT EXISTS {view} AS " + current)
        return
    observed = spark.sql(f"""SELECT v.view_definition AS definition, t.table_owner=current_user() AS owned
        FROM {catalog}.information_schema.views v
        JOIN {catalog}.information_schema.tables t USING(table_catalog,table_schema,table_name)
        WHERE v.table_schema='retail_gold' AND v.table_name='active_model_monitoring'
        LIMIT 2""").collect()
    if len(observed) == 1 and observed[0].definition == current:
        return
    if len(observed) == 1 and observed[0].owned is True and observed[0].definition in (previous, previous_tie_safe):
        spark.sql(f"ALTER VIEW {view} AS " + current)
        return
    print("Monitor view differs from the reviewed owner or definition. Preserved for manual review.")
