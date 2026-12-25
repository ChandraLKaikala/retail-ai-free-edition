"""Read-only SQL clients and review artifacts for immutable Retail candidates.

No table, view, dashboard, Genie space, application binding or permission is
changed here. A caller explicitly selects the isolated candidate catalog. The
SQL adapter lets an App reuse the same release resolver as Spark notebooks,
including its duplicate-head, identity, version and publication fences.
"""

from copy import deepcopy
import json
import re
from types import SimpleNamespace

from retail_candidate_release import (
    MAX_EPOCH, parse_release_head, relation_sql, release_locations,
    resolve_candidate_release, validate_head_manifest, validate_release_manifest,
)
from retail_monetary_contract import money_ratio_sql

MONEY_METRICS = {"revenue", "customers", "channels"}
MONEY_CHAT = {"revenue", "customers", "products", "stores"}
FINANCIAL_LABEL = "USD exact-decimal batch revenue, net of approved refunds"
STREAM_LABEL = "USD pre-refund revenue from latest retained order states; tax excluded"


def validate_resolution(resolution, kind=None):
    """Validate an exported binding structurally; this is not live verification."""
    if not isinstance(resolution, dict) or set(resolution) != {"head", "release", "bindings"}:
        raise ValueError("Expected an exact published release resolution")
    manifest = validate_release_manifest(resolution["release"])
    head = resolution["head"]
    if not isinstance(head, dict):
        raise ValueError("A published release head is required")
    pin_keys = {"table", "table_id", "version"}
    row_keys = {"candidate_kind", "epoch"}
    state_keys = {"release_id", "release_table", "operation_id", "frontier_sources", "action", "approval_reference"}
    if set(head) != pin_keys | row_keys | state_keys:
        raise ValueError("Unexpected release head evidence")
    parsed = parse_release_head({**{key: head[key] for key in row_keys},
                                 "state_json": json.dumps({key: head[key] for key in state_keys}, sort_keys=True, separators=(",", ":"))},
                                {key: head[key] for key in pin_keys})
    if (parsed != head or head["epoch"] == 0 or manifest["release_id"] != head["release_id"]
            or manifest["candidate_kind"] != head["candidate_kind"]
            or (kind is not None and kind != manifest["candidate_kind"])
            or head["table"] != release_locations(manifest["target_catalog"], manifest["candidate_kind"])["head_table"]
            or json.dumps(resolution["bindings"], sort_keys=True, allow_nan=False)
            != json.dumps(manifest["outputs"], sort_keys=True, allow_nan=False)):
        raise ValueError("Reader binding differs from its published release")
    validate_head_manifest(head, manifest)
    return resolution


class _Row(SimpleNamespace):
    def asDict(self):
        return vars(self).copy()


class _Rows:
    def __init__(self, rows):
        self.rows = rows
        self.columns = list(rows[0]) if rows else []

    def first(self):
        return _Row(**self.rows[0]) if self.rows else None

    def limit(self, count):
        if count != 2:
            raise ValueError("Metadata reads are limited to two rows")
        return self

    def collect(self):
        return [_Row(**row) for row in self.rows]


def _integer(value):
    if isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value):
        value = int(value)
    if type(value) is int and 0 <= value <= MAX_EPOCH:
        return value
    raise ValueError("Invalid integer in SQL release metadata")


class _VersionReader:
    def __init__(self, session, version):
        self.session, self.version = session, version

    def table(self, table):
        self.session.identifier(table)
        return self.session.execute(f"SELECT * FROM {table} VERSION AS OF {self.version} LIMIT 2")


class _SqlReleaseSession:
    """Only the read subset used by the shared resolver; no mutation API."""
    def __init__(self, execute, catalog):
        release_locations(catalog, "money")
        self._execute, self.catalog_name = execute, catalog
        self.catalog = SimpleNamespace(tableExists=self.exists)
        self.read = SimpleNamespace(option=self.option)

    def identifier(self, table):
        if not isinstance(table, str) or not re.fullmatch(
                re.escape(self.catalog_name) + r"\.retail_v2_candidates\.(?:money|stream)_(?:release_head|[0-9a-f]{64}_[a-z][a-z0-9_]{0,47})", table):
            raise ValueError("SQL release reads must stay in the selected candidate namespace")
        return table

    def execute(self, statement):
        rows = self._execute(statement)
        if (not isinstance(rows, list) or len(rows) > 2 or any(not isinstance(row, dict) or "error" in row for row in rows)
                or len(json.dumps(rows, default=str).encode()) > 2_000_000):
            raise RuntimeError("Candidate release metadata is unavailable or exceeds its budget")
        if rows:
            columns = list(rows[0])
            if (not columns or any(not isinstance(name, str) or not name.strip() for name in columns)
                    or len({name.casefold() for name in columns}) != len(columns)
                    or any(set(row) != set(columns) for row in rows)):
                raise RuntimeError("Candidate SQL release data has an ambiguous column shape")
        normalized = []
        for row in rows:
            row = row.copy()
            for name in ("epoch", "version"):
                if name in row:
                    row[name] = _integer(row[name])
            normalized.append(row)
        return _Rows(normalized)

    def exists(self, table):
        self.identifier(table)
        name = table.rsplit(".", 1)[1]
        rows = self.execute(f"SELECT table_name FROM {self.catalog_name}.information_schema.tables "
                            f"WHERE table_schema = 'retail_v2_candidates' AND table_name = '{name}' LIMIT 2").rows
        if len(rows) > 1 or any(row != {"table_name": name} for row in rows):
            raise RuntimeError("Ambiguous candidate relation identity")
        return bool(rows)

    def option(self, name, version):
        if name != "versionAsOf" or type(version) is not int or version < 0:
            raise ValueError("Only an exact Delta version is supported")
        return _VersionReader(self, version)

    def sql(self, statement):
        match = re.fullmatch(r"DESCRIBE (DETAIL|HISTORY) ([A-Za-z0-9_.]+)( LIMIT 1)?", statement)
        if not match or (match[1] == "HISTORY") != bool(match[3]):
            raise ValueError("Unreviewed metadata statement")
        self.identifier(match[2])
        return self.execute(statement)


def resolve_sql_release(execute, catalog, kind="money"):
    """SDK transport must enforce row/byte limits and never return partial data."""
    return resolve_candidate_release(_SqlReleaseSession(execute, catalog), catalog, kind)


def assert_sql_release_current(execute, resolution):
    validate_resolution(resolution)
    manifest = resolution["release"]
    # Recheck UUIDs as well as the head. A table recreated under the same name
    # can have a different version 0 while the publication head stays unchanged.
    if resolve_sql_release(execute, manifest["target_catalog"], manifest["candidate_kind"]) != resolution:
        raise RuntimeError("Candidate release changed during the consumer request")


def money_queries(resolution):
    """Bounded App projections; money remains DECIMAL through SQL aggregation."""
    validate_resolution(resolution, "money")
    relation = lambda name: relation_sql(resolution["bindings"][name])
    daily, customers = relation("daily_sales_summary"), relation("customer_kpis")
    aov = money_ratio_sql('SUM(total_revenue)', 'SUM(total_orders)')
    customer_average = money_ratio_sql('SUM(total_revenue)', 'COUNT(total_revenue)')
    revenue = f"SELECT channel, ROUND(SUM(total_revenue), 2) AS revenue, SUM(total_orders) AS orders, {aov} AS aov FROM {daily} GROUP BY channel ORDER BY revenue DESC LIMIT 1000"
    return {
        "metrics": {
            "revenue": f"SELECT ROUND(SUM(total_revenue), 2) AS total_revenue, SUM(total_orders) AS total_orders, {aov} AS avg_order_value FROM {daily}",
            "customers": f"SELECT COUNT(*) AS customer_count, {customer_average} AS avg_revenue, {aov} AS avg_aov, SUM(total_orders) AS total_orders FROM {customers}",
            "channels": f"SELECT channel, ROUND(SUM(total_revenue), 2) AS revenue, SUM(total_orders) AS orders FROM {daily} GROUP BY channel ORDER BY revenue DESC LIMIT 1000",
        },
        "chat": {
            "revenue": revenue,
            "customers": f"SELECT full_name, customer_segment, total_revenue, total_orders, avg_order_value FROM {customers} ORDER BY total_revenue DESC LIMIT 10",
            "products": f"SELECT product_name, total_revenue AS net_revenue, approved_refunds AS refunds, avg_review_rating AS rating_avg FROM {relation('product_kpis')} ORDER BY net_revenue DESC LIMIT 10",
            "stores": f"SELECT store_name, total_revenue, total_orders FROM {relation('store_performance')} ORDER BY total_revenue DESC LIMIT 10",
        },
    }


def render_consumer_artifacts(dashboard, genie, money, stream):
    """Return new review copies, preserving every unmodified dataset/widget.

    Dashboard SQL and Genie examples pin these release versions. Genie attaches
    immutable named tables; its instruction text cannot enforce a version clause
    on arbitrary generated SQL. Publishing any newer asset is a separate
    approval; the optional App follows the approved head on its next request.
    """
    validate_resolution(money, "money")
    validate_resolution(stream, "stream")
    result_dashboard, result_genie = deepcopy(dashboard), deepcopy(genie)
    datasets = {row["name"]: row for row in result_dashboard["datasets"]}
    if len(datasets) != len(result_dashboard["datasets"]) or not {"customer_360", "live_sales_minute"} <= set(datasets):
        raise ValueError("Dashboard dataset contract changed")
    old_customer = "`workspace`.`retail_gold`.`customer_360`"
    customer_sql = "".join(datasets["customer_360"]["queryLines"])
    legacy_gate = (" WHERE EXISTS (SELECT COUNT(*) FROM `workspace`.`retail_monitoring`.`curation_publication` "
                   "WHERE dataset_group='retail_silver_gold' HAVING COUNT(*)=1 AND COUNT(CASE WHEN status='PUBLISHED' "
                   "AND LENGTH(TRIM(publication_id))>0 AND LENGTH(TRIM(published_version))>0 "
                   "AND published_version=candidate_version AND published_at IS NOT NULL THEN 1 END)=1)")
    # Only replace reviewed projections. An added join or filter must not be
    # silently carried over to a new source or discarded in a rewrite.
    customer_fields = ("record_marker", "customer_id", "full_name", "customer_segment", "country", "status",
                       "total_orders", "total_revenue", "avg_order_value", "days_since_last_order", "tenure_days",
                       "loyalty_points", "baseline_3yr_clv", "clv_tier", "recency_risk")
    stream_columns = ("record_marker", "event_minute", "channel", "order_count", "unique_customers",
                      "gross_sales", "discounts", "revenue", "avg_order_value")
    def projection(fields):
        return "SELECT 1 AS " + ", ".join(f"`{name}`" for name in fields) + " FROM "
    if customer_sql != projection(customer_fields) + old_customer + legacy_gate:
        raise ValueError("Review the changed customer dashboard query before rendering")
    if "".join(datasets["live_sales_minute"]["queryLines"]) != (
            projection(stream_columns) + "`workspace`.`retail_gold`.`live_sales_minute`"):
        raise ValueError("Review the changed stream dashboard query before rendering")
    for name, resolution in (("customer_360", money), ("live_sales_minute", stream)):
        datasets[name].update(catalog=resolution["release"]["target_catalog"],
                              schema=resolution["release"]["plan"]["target_schema"])
    datasets["customer_360"]["queryLines"] = [
        projection(customer_fields) + relation_sql(money["bindings"]["customer_360"])]
    datasets["customer_360"]["displayName"] = "Exact-decimal customer revenue · pinned release"
    stream_fields = ("event_minute", "channel", "order_attempt_count", "recognized_order_count", "cancelled_order_count", "returned_order_count",
                     "order_attempt_customer_count", "recognized_customer_count", "gross_sales", "discounts", "taxes",
                     "pre_refund_revenue", "avg_pre_refund_order_value", "stream_contract", "money_contract", "revenue_basis")
    # Names/grain are checked against the source schema, never inferred from old
    # dashboard aliases such as revenue or order_count.
    fields = {field["name"] for field in stream["bindings"]["minute_metrics"]["schema"]["fields"]}
    if not set(stream_fields) <= fields:
        raise ValueError("Stream release is missing the reviewed consumer fields")
    datasets["live_sales_minute"]["queryLines"] = ["SELECT 1 AS record_marker, " + ", ".join(stream_fields) + " FROM " + relation_sql(stream["bindings"]["minute_metrics"])]
    datasets["live_sales_minute"]["displayName"] = "Latest-state pre-refund sales · pinned triggered snapshot"
    renamed = {"revenue": "pre_refund_revenue", "order_count": "recognized_order_count"}
    for page in result_dashboard["pages"]:
        for item in page.get("layout", []):
            widget = item.get("widget", {})
            if widget.get("name") == "header":
                widget["multilineTextboxSpec"]["lines"] = [
                    "## Retail candidate financial release\n",
                    FINANCIAL_LABEL + ". " + STREAM_LABEL + ". These are pinned triggered snapshots, not continuous live metrics.\n",
                    f"Money release {money['head']['release_id']}; stream release {stream['head']['release_id']}. Quality, forecasts and models retain their separate existing sources.",
                ]
            if any(q.get("query", {}).get("datasetName") == "live_sales_minute" for q in widget.get("queries", [])):
                def rewrite(value):
                    if isinstance(value, dict):
                        return {key: rewrite(item) for key, item in value.items()}
                    if isinstance(value, list):
                        return [rewrite(item) for item in value]
                    if isinstance(value, str):
                        for old, new in renamed.items():
                            value = re.sub(r"\b" + old + r"\b", new, value)
                        return value
                    return value
                updated = rewrite(widget)
                title = "Pre-refund revenue by channel (latest order state)" if widget["name"] == "revenue_by_channel" else "Recognized latest-state orders by event minute"
                updated["spec"]["frame"]["title"] = title
                if widget["name"] == "revenue_by_channel":
                    updated["spec"]["encodings"]["y"]["displayName"] = "Pre-refund revenue (USD)"
                widget.clear(); widget.update(updated)
    source = "workspace.retail_gold.daily_sales_summary"
    target = money["bindings"]["daily_sales_summary"]
    replaced = 0
    for table in result_genie["data_sources"]["tables"]:
        if table["identifier"] == source:
            table["identifier"] = target["table"]
            replaced += 1
    if replaced != 1:
        raise ValueError("Genie financial source contract changed")
    examples = result_genie["instructions"]["example_question_sqls"]
    sales = [item for item in examples if "daily_sales_summary" in "".join(item["sql"]).lower()]
    reviewed = f"SELECT channel, ROUND(SUM(total_revenue), 2) AS revenue FROM {source} GROUP BY channel ORDER BY revenue DESC"
    if len(sales) != 1 or "".join(sales[0]["sql"]) != reviewed:
        raise ValueError("Review the changed Genie financial example before rendering")
    sales[0]["sql"] = [reviewed.replace(source, relation_sql(target))]
    result_genie["instructions"]["text_instructions"][0]["content"].append(
        FINANCIAL_LABEL + f". Sales use immutable money release {money['head']['release_id']} at Delta version {target['version']}; "
        f"include VERSION AS OF {target['version']} for financial queries over this attached candidate table. "
        "quality and anomaly data have separate existing publication identities. The stream pre-refund metric is not refund-adjusted batch revenue. "
        "Do not join unrelated release generations or interpret synthetic business outputs as measured commercial benefit."
    )
    return {"dashboard": result_dashboard, "genie": result_genie,
            "bindings": {"money": money, "stream": stream},
            "status": "RENDERED_REQUIRES_NATIVE_VALIDATION_AND_SEPARATE_ASSET_APPROVAL",
            "live_changes": False}
