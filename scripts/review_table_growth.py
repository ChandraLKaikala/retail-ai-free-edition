"""Report the age distribution of Retail recovery, scoring and monitoring tables."""
import argparse
import json
import re

from review_ml_retention import read_inventory

# Age is a review signal. Each table has different recovery and lineage consumers.
TABLES = {
    "retail_monitoring.ingestion_manifest": ("started_at", "protect ingestion replay and committed coverage"),
    "retail_ml.churn_predictions": ("scored_at", "protect current published scores"),
    "retail_ml.churn_monitor_sample": ("feature_cutoff", "review only matured, summarized cohorts"),
    "retail_ml.model_monitor_history": ("feature_cutoff", "protect delayed outcomes and release lineage"),
    "retail_ml.scoring_feature_profiles": ("feature_cutoff", "protect historical drift comparisons"),
    "retail_ml.verified_releases": ("published_at", "protect serving and rollback references"),
    "retail_monitoring.streaming_metrics": ("batch_finished_at", "protect stream recovery evidence"),
    "retail_monitoring.pipeline_runs": ("start_time", "review operational audit requirements"),
    "retail_quality.quality_results_history": ("evaluated_at", "review historical quality trends"),
    "retail_monitoring.validation_results_history": ("evaluated_at", "review historical validation trends"),
}


def growth_query(catalog):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Expected a catalog identifier")
    selects = []
    for table, (stamp, _) in TABLES.items():
        selects.append(f"""SELECT '{table}' AS asset, count(*) AS total,
            count_if({stamp} IS NULL) AS missing_date,
            count_if(to_date({stamp}) > current_date()) AS future_date,
            count_if(to_date({stamp}) BETWEEN date_sub(current_date(),29) AND current_date()) AS recent_30d,
            count_if(to_date({stamp}) < date_sub(current_date(),365)) AS older_than_365d,
            min(to_date({stamp})) AS earliest, max(to_date({stamp})) AS latest
            FROM {catalog}.{table}""")
    return " UNION ALL ".join(selects)


def summarize(rows):
    result = {}
    for row in rows:
        if len(row) != 8 or row[0] not in TABLES or row[0] in result:
            raise ValueError("Unexpected or duplicate growth inventory row")
        asset, *values = row
        total, missing, future, recent, older = map(int, values[:5])
        if min(total, missing, future, recent, older) < 0 or missing + future + recent + older > total:
            raise ValueError("Inconsistent growth inventory counts")
        result[asset] = dict(rows=total, undated=missing, future=future, recent_30d=recent,
                             older_than_365d=older, earliest=values[5], latest=values[6],
                             review=TABLES[asset][1])
    if result.keys() != TABLES.keys():
        raise ValueError("Incomplete growth inventory")
    return result


if __name__ == "__main__":
    from databricks.sdk import WorkspaceClient

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", default="workspace")
    args = parser.parse_args()
    query = growth_query(args.catalog)
    rows = read_inventory(WorkspaceClient().statement_execution, args.warehouse_id, query)
    print(json.dumps(summarize(rows), indent=2, sort_keys=True))
