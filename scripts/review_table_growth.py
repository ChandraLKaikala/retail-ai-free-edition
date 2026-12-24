"""Report aggregate ages of Retail recovery, scoring and optional GenAI evidence."""
from datetime import date, timedelta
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

# Optional evaluation tables may not exist when the GenAI component has not run.
# These dates are the authored interaction/evaluation dates, not deletion cutoffs.
GENAI_TABLES = {
    "retail_genai.agent_interactions": ("created_at", "protect authored evaluation interactions and retained run references"),
    "retail_genai.evaluation_results": ("evaluated_at", "protect latest evaluation, retained Delta versions and pinned consumers"),
}


def growth_query(catalog, *, include_genai=False):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Expected a catalog identifier")
    selects = []
    tables = {**TABLES, **GENAI_TABLES} if include_genai else TABLES
    for table, (stamp, _) in tables.items():
        selects.append(f"""SELECT '{table}' AS asset, count(*) AS total,
            count_if(TRY_CAST({stamp} AS DATE) IS NULL) AS missing_date,
            count_if(TRY_CAST({stamp} AS DATE) > current_date()) AS future_date,
            count_if(TRY_CAST({stamp} AS DATE) BETWEEN date_sub(current_date(),29) AND current_date()) AS recent_30d,
            count_if(TRY_CAST({stamp} AS DATE) < date_sub(current_date(),365)) AS older_than_365d,
            min(TRY_CAST({stamp} AS DATE)) AS earliest, max(TRY_CAST({stamp} AS DATE)) AS latest, current_date() AS measured_on
            FROM {catalog}.{table}""")
    return " UNION ALL ".join(selects)


def parse_date(raw):
    if not isinstance(raw, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", raw):
        raise ValueError("Invalid growth inventory date")
    return date.fromisoformat(raw)


def contains(bounds, value):
    low, high = bounds
    return (low is None or low <= value) and (high is None or value <= high)


def summarize(rows, *, include_genai=False):
    tables = {**TABLES, **GENAI_TABLES} if include_genai else TABLES
    result = {}
    report_dates = set()
    for row in rows:
        if (not isinstance(row, (list, tuple)) or len(row) != 9
                or not isinstance(row[0], str) or row[0] not in tables or row[0] in result):
            raise ValueError("Unexpected or duplicate growth inventory row")
        asset, *values = row
        if any(not (type(value) is int and 0 <= value <= 2**63 - 1
                   or isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value))
               for value in values[:5]):
            raise ValueError("Invalid growth inventory count")
        total, missing, future, recent, older = map(int, values[:5])
        if total > 2**63 - 1 or missing + future + recent + older > total:
            raise ValueError("Inconsistent growth inventory counts")
        measured = parse_date(values[7])
        if not date.min + timedelta(days=366) <= measured < date.max:
            raise ValueError("Growth inventory date cannot support its age intervals")
        report_dates.add(measured)
        middle = total - missing - future - recent - older
        if total == missing:
            if any(value is not None for value in values[5:7]):
                raise ValueError("Undated growth inventory has date bounds")
        else:
            first, last = (parse_date(value) for value in values[5:7])
            intervals = [(None, measured-timedelta(days=366), older),
                         (measured-timedelta(days=365), measured-timedelta(days=30), middle),
                         (measured-timedelta(days=29), measured, recent),
                         (measured+timedelta(days=1), None, future)]
            occupied = [(low, high) for low, high, count in intervals if count]
            if (first > last or (total - missing == 1 and first != last)
                    or not contains(occupied[0], first) or not contains(occupied[-1], last)):
                raise ValueError("Growth inventory date bounds contradict age counts")
        result[asset] = dict(measured_on=measured.isoformat(), days_30_to_365=middle, rows=total, undated=missing, future=future, recent_30d=recent,
                             older_than_365d=older, earliest=values[5], latest=values[6],
                             review=tables[asset][1])
    if len(report_dates) > 1:
        raise ValueError("Growth inventory dates differ across tables")
    if result.keys() != tables.keys():
        raise ValueError("Incomplete growth inventory")
    return result


if __name__ == "__main__":
    from databricks.sdk import WorkspaceClient

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--include-genai", action="store_true",
                        help="Also inventory both existing optional GenAI evidence tables; fail if either is unavailable")
    args = parser.parse_args()
    query = growth_query(args.catalog, include_genai=args.include_genai)
    rows = read_inventory(WorkspaceClient().statement_execution, args.warehouse_id, query)
    print(json.dumps(summarize(rows, include_genai=args.include_genai), indent=2, sort_keys=True))
