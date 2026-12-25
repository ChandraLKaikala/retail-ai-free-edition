"""Offline release/SQL/App protocol checks; no native permissions or runtime."""

from copy import deepcopy
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "RetailAI_EndToEnd_Lakehouse"))
import retail_candidate_consumers as consumers
import retail_candidate_materialization as candidate
import retail_candidate_release as release
import test_candidate_release as storage


@pytest.fixture(autouse=True)
def fake_storage_content(monkeypatch):
    monkeypatch.setattr(candidate, "frame_content_evidence", storage.content)


def resolution(kind="stream"):
    store = storage.Store()
    sources = {}
    for name in ("orders", "returns"):
        table = "workspace.retail_bronze." + name
        store.install(table, storage.Frame(store, [], "order_id string"), 5)
        sources[name] = release.table_pin(store, table)
    if kind == "money":
        from retail_money_migration import MONEY_INPUTS, OUTPUT_KEYS
        names = {*OUTPUT_KEYS, *("bronze_" + name for name in MONEY_INPUTS)}
    else:
        names = {"order_state", "minute_metrics"}
    frames = {}
    for name in names:
        fields = "amount string"
        if name == "minute_metrics":
            fields = ",".join(key + " string" for key in (
                "event_minute", "channel", "order_attempt_count", "recognized_order_count", "cancelled_order_count",
                "returned_order_count", "order_attempt_customer_count", "recognized_customer_count", "gross_sales", "discounts",
                "taxes", "pre_refund_revenue", "avg_pre_refund_order_value", "stream_contract", "money_contract", "revenue_basis"))
        frames[name] = storage.Frame(store, [tuple("27.00" for _ in fields.split(","))], fields)
    receipt = {"sources": sources, "module_sha256": {"retail_realtime_sales.py": hashlib.sha256(
        (ROOT / "RetailAI_EndToEnd_Lakehouse/retail_realtime_sales.py").read_bytes()).hexdigest()},
        "candidate_outputs": {name: frame.schema.jsonValue() for name, frame in frames.items()},
        "candidate_content": candidate.output_content_evidence(frames), "persistent_mutations": False,
        "status": {"stream": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL",
                   "money": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL"}[kind]}
    receipt["receipt_sha256"] = candidate._digest(receipt)
    prepared = candidate.materialize_candidate(store, frames, receipt, storage.CAT, kind, storage.APPROVAL, True)
    storage.publish(store, prepared["plan"])
    return store, release.resolve_candidate_release(store, storage.CAT, kind)


def transport(store, calls):
    def execute(statement):
        calls.append(statement)
        if statement.startswith("DESCRIBE "):
            row = dict(store.sql(statement).first())
        elif statement.startswith("SELECT table_name FROM "):
            name = re.search(r"table_name = '([^']+)'", statement)[1]
            return [{"table_name": name}] if f"{storage.CAT}.retail_v2_candidates.{name}" in store.tables else []
        else:
            match = re.fullmatch(r"SELECT \* FROM ([A-Za-z0-9_.]+) VERSION AS OF (\d+) LIMIT 2", statement)
            assert match, statement
            rows = [dict(row) for row in store.tables[match[1]]["versions"][int(match[2])].limit(2).collect()]
            for row in rows:
                if "epoch" in row:
                    row["epoch"] = str(row["epoch"])
            return rows
        return [{name: str(value) if name == "version" else value for name, value in row.items()}]
    return execute


def test_sql_sdk_resolver_matches_spark_resolution_and_allows_later_raw_ingestion():
    store, expected = resolution()
    for pin in expected["release"]["plan"]["source_receipt"]["sources"].values():
        store.append(pin["table"], store.table(pin["table"]))
    writes, calls = list(store.writes), []
    execute = transport(store, calls)
    actual = consumers.resolve_sql_release(execute, storage.CAT, "stream")
    assert actual == expected
    consumers.assert_sql_release_current(execute, actual)
    assert store.writes == writes
    assert all(sql.startswith(("SELECT", "DESCRIBE")) for sql in calls)
    assert all("workspace.retail_bronze" not in sql for sql in calls)


@pytest.mark.parametrize("fault", ["duplicate_head", "output_version", "output_identity", "missing_history", "manifest_version"])
def test_sql_reader_rejects_incomplete_corrupt_or_recreated_release(fault):
    store, resolved = resolution()
    head = resolved["head"]["table"]
    output = resolved["bindings"]["order_state"]["table"]
    if fault == "duplicate_head":
        frame = store.table(head)
        store.append(head, storage.Frame(store, frame.rows * 2, frame.text))
    elif fault == "output_version":
        store.append(output, store.table(output))
    elif fault == "output_identity":
        store.install(output, store.table(output))
    elif fault == "missing_history":
        store.tables[resolved["head"]["release_table"]]["versions"].clear()
    else:
        table = resolved["head"]["release_table"]
        store.append(table, store.table(table))
    with pytest.raises((RuntimeError, ValueError, KeyError)):
        consumers.resolve_sql_release(transport(store, []), storage.CAT, "stream")


@pytest.mark.parametrize("changed_relation", ["head", "output"])
def test_response_fence_rejects_a_new_head_and_invalid_identifiers_without_queries(changed_relation):
    store, resolved = resolution()
    if changed_relation == "head":
        table = resolved["head"]["table"]
        store.append(table, store.table(table))
    else:
        table = resolved["bindings"]["order_state"]["table"]
        store.install(table, store.table(table))
    with pytest.raises(RuntimeError, match="changed"):
        consumers.assert_sql_release_current(transport(store, []), resolved)
    calls = []
    for catalog in ("workspace", storage.CAT + ";DELETE", "careflow360"):
        with pytest.raises(ValueError):
            consumers.resolve_sql_release(lambda sql: calls.append(sql), catalog)
    assert not calls


@pytest.mark.parametrize("rows", [
    [{"epoch": True}], [{"epoch": "-1"}], [{"epoch": "1.0"}], [{"error": "private diagnostic"}], [{}, {}, {}],
    [{"version": 2**63}], [{"version": str(2**63)}], [{"epoch": 2**63}],
    [{"version": "0"}, {"epoch": "0"}], [{"version": "0", "VERSION": "0"}],
])
def test_transport_errors_and_ambiguous_integer_shapes_are_rejected(rows):
    session = consumers._SqlReleaseSession(lambda _: rows, storage.CAT)
    with pytest.raises((RuntimeError, ValueError)):
        session.execute("DESCRIBE HISTORY " + storage.CAT + ".retail_v2_candidates.money_release_head LIMIT 1")


def test_money_queries_use_pinned_relations_and_keep_binary_floats_out_of_sql():
    _, money = resolution("money")
    queries = consumers.money_queries(money)
    assert set(queries["metrics"]) == consumers.MONEY_METRICS
    assert set(queries["chat"]) == consumers.MONEY_CHAT
    for statement in [*queries["metrics"].values(), *queries["chat"].values()]:
        assert "VERSION AS OF 0" in statement
        assert "DOUBLE" not in statement.upper() and "workspace.retail_gold" not in statement
    altered = deepcopy(money)
    altered["bindings"]["customer_kpis"]["table"] = "workspace.careflow_gold.patient360"
    with pytest.raises(ValueError):
        consumers.money_queries(altered)


def test_dashboard_and_genie_review_assets_preserve_nonfinancial_sources_and_label_stream_basis():
    _, money = resolution("money")
    _, stream = resolution("stream")
    dashboard = json.loads((ROOT / "dashboards/retail_gold_explorer.lvdash.json").read_text())
    genie = json.loads((ROOT / "extensions/genie/retail_ai_space.json").read_text())
    before_dashboard, before_genie = deepcopy(dashboard), deepcopy(genie)
    rendered = consumers.render_consumer_artifacts(dashboard, genie, money, stream)
    assert dashboard == before_dashboard and genie == before_genie
    old = {row["name"]: row for row in dashboard["datasets"]}
    new = {row["name"]: row for row in rendered["dashboard"]["datasets"]}
    for name in old.keys() - {"customer_360", "live_sales_minute"}:
        assert old[name] == new[name]
    query = "".join(new["live_sales_minute"]["queryLines"])
    assert "pre_refund_revenue" in query and "recognized_order_count" in query and "VERSION AS OF 0" in query
    assert " AS revenue" not in query and " AS order_count" not in query
    widgets = [item["widget"] for page in rendered["dashboard"]["pages"] for item in page["layout"]]
    revenue = next(widget for widget in widgets if widget["name"] == "revenue_by_channel")
    assert revenue["spec"]["frame"]["title"].startswith("Pre-refund")
    assert "pre_refund_revenue" in revenue["queries"][0]["query"]["fields"][1]["expression"]
    assert rendered["live_changes"] is False
    assert rendered["genie"]["data_sources"]["tables"][1]["identifier"] == money["bindings"]["daily_sales_summary"]["table"]
    changed = deepcopy(dashboard)
    changed["datasets"][0]["queryLines"][0] += " AND country = 'US'"
    with pytest.raises(ValueError, match="changed customer dashboard"):
        consumers.render_consumer_artifacts(changed, genie, money, stream)


def test_offline_export_is_create_only_and_packages_exact_optional_app_sources(tmp_path):
    _, money = resolution("money")
    _, stream = resolution("stream")
    money_file, stream_file = tmp_path / "money.json", tmp_path / "stream.json"
    money_file.write_text(json.dumps(money)); stream_file.write_text(json.dumps(stream))
    spec = importlib.util.spec_from_file_location("prepare_candidate_consumers", ROOT / "scripts/prepare_candidate_consumers.py")
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    output = tmp_path / "review"
    evidence = module.prepare(money_file, stream_file, output)
    assert evidence["live_changes"] is False
    assert (output / "app/app.py").read_bytes() == (ROOT / "extensions/app/app.py").read_bytes()
    assert json.loads((output / "proposed_app_environment.json").read_text())["apply_status"] == "REQUIRES_SEPARATE_APPROVAL"
    with pytest.raises(FileExistsError):
        module.prepare(money_file, stream_file, output)
    money_file.write_text('{"head":{},"head":{}}')
    with pytest.raises(ValueError, match="Duplicate JSON"):
        module.read_json(money_file)



def test_offline_input_requires_a_bounded_regular_strict_json_file(tmp_path):
    spec = importlib.util.spec_from_file_location("prepare_candidate_consumers", ROOT / "scripts/prepare_candidate_consumers.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    evidence = tmp_path / "input.json"
    for raw in (b'{"metadata":NaN}', b'{"metadata":Infinity}', b'{"metadata":-Infinity}'):
        evidence.write_bytes(raw)
        with pytest.raises(ValueError, match="Nonfinite JSON"):
            module.read_json(evidence)
    evidence.write_text("é" * 2_000_001, encoding="utf-8")
    with pytest.raises(ValueError, match="bounded metadata"):
        module.read_json(evidence)
    with pytest.raises(ValueError, match="regular file"):
        module.read_json(tmp_path)


def load_app(monkeypatch):
    """Load actual App endpoints with only Flask/SDK services replaced."""
    from types import ModuleType, SimpleNamespace
    class Flask:
        def __init__(self, name):
            self.config, self.logger = {}, SimpleNamespace(warning=lambda *_: None)
        def after_request(self, function):
            return function
        def route(self, *args, **kwargs):
            return lambda function: function
    flask = ModuleType("flask")
    flask.Flask, flask.jsonify = Flask, lambda value: value
    flask.request = SimpleNamespace(get_json=lambda **_: {"message": "show revenue"})
    sdk, sql = ModuleType("databricks.sdk"), ModuleType("databricks.sdk.service.sql")
    sdk.WorkspaceClient = lambda: None
    sql.ExecuteStatementRequestOnWaitTimeout = SimpleNamespace(CANCEL="CANCEL")
    for name, module in (("flask", flask), ("databricks", ModuleType("databricks")),
                         ("databricks.sdk", sdk), ("databricks.sdk.service", ModuleType("databricks.sdk.service")),
                         ("databricks.sdk.service.sql", sql)):
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setenv("RETAIL_MONEY_CANDIDATE_CATALOG", storage.CAT)
    spec = importlib.util.spec_from_file_location("retail_candidate_app_test", ROOT / "extensions/app/app.py")
    app = importlib.util.module_from_spec(spec); spec.loader.exec_module(app)
    return app


def test_optional_app_reads_candidate_money_without_legacy_financial_fallback(monkeypatch):
    store, resolved = resolution("money")
    app = load_app(monkeypatch)
    calls, legacy = [], []
    metadata = transport(store, calls)
    candidate_queries = consumers.money_queries(resolved)
    statements = {sql for group in candidate_queries.values() for sql in group.values()}
    def execute(sql):
        if sql in statements:
            calls.append(sql)
            return [{"total_revenue": "9007199254740993.01", "total_orders": "1"}]
        return metadata(sql)
    monkeypatch.setattr(app, "_execute_sql", execute)
    # No current legacy publication: candidate financial data remains available
    # and unrelated quality data stays explicitly unavailable.
    monkeypatch.setattr(app, "run_sql", lambda sql: legacy.append(sql) or [{"error": "unavailable"}])
    actual = app.metrics()
    assert actual["revenue"]["total_revenue"] == "9007199254740993.01"
    assert actual["financial_release"]["release_id"] == resolved["head"]["release_id"]
    assert "quality" in actual["unavailable"]
    assert not ({app.METRIC_QUERIES[name] for name in consumers.MONEY_METRICS} & set(legacy))
    assert app.metrics_cache["value"] is None
    answer = app.chat()
    assert resolved["head"]["release_id"] in answer["response"]
    assert consumers.FINANCIAL_LABEL in answer["response"]
    app.request.get_json = lambda **_: {"message": "What is total revenue?"}
    before = len(calls)
    answer = app.chat()
    assert resolved["head"]["release_id"] in answer["response"]
    assert candidate_queries["metrics"]["revenue"] in calls[before:]
    assert candidate_queries["chat"]["revenue"] not in calls[before:]
    # The candidate executor's own allowlist does not permit user SQL.
    context = app._candidate_context()
    before = len(calls)
    assert context["execute"]("DELETE FROM private.secret") == [{"error": "Candidate query is not approved."}]
    assert len(calls) == before


def test_optional_app_drops_all_candidate_financial_values_if_head_changes(monkeypatch):
    store, resolved = resolution("money")
    app = load_app(monkeypatch)
    metadata = transport(store, [])
    statements = {sql for group in consumers.money_queries(resolved).values() for sql in group.values()}
    changed = []
    def execute(sql):
        if sql in statements:
            if not changed:
                changed.append(True)
                head = resolved["head"]["table"]
                store.append(head, store.table(head))
            return [{"total_revenue": "27.00"}]
        return metadata(sql)
    monkeypatch.setattr(app, "_execute_sql", execute)
    monkeypatch.setattr(app, "run_sql", lambda _: [{"error": "unavailable"}])
    result = app.metrics()
    # With no usable legacy result, failed candidate fencing produces 503.
    assert result[1] == 503
    assert app.metrics_cache["value"] is None


def test_offline_export_cannot_substitute_boolean_for_version_zero():
    _, money = resolution("money")
    exported = json.loads(json.dumps(money))
    exported["bindings"]["daily_sales_summary"]["version"] = False
    with pytest.raises(ValueError):
        consumers.validate_resolution(exported)


def test_rendered_dataset_defaults_and_genie_examples_follow_pinned_release():
    _, money = resolution("money")
    _, stream = resolution()
    dashboard = json.loads((ROOT / "dashboards/retail_gold_explorer.lvdash.json").read_text())
    genie = json.loads((ROOT / "extensions/genie/retail_ai_space.json").read_text())
    rendered = consumers.render_consumer_artifacts(dashboard, genie, money, stream)
    for dataset in rendered["dashboard"]["datasets"]:
        if dataset["name"] in ("customer_360", "live_sales_minute"):
            assert (dataset["catalog"], dataset["schema"]) == (storage.CAT, "retail_v2_candidates")


@pytest.mark.parametrize("fault", ["stale_genie", "missing_genie", "stream_filter", "customer_join"])
def test_unreviewed_financial_query_cannot_be_rewritten_or_silently_lost(fault):
    _, money = resolution("money")
    _, stream = resolution()
    dashboard = json.loads((ROOT / "dashboards/retail_gold_explorer.lvdash.json").read_text())
    genie = json.loads((ROOT / "extensions/genie/retail_ai_space.json").read_text())
    datasets = {item["name"]: item for item in dashboard["datasets"]}
    examples = genie["instructions"]["example_question_sqls"]
    if fault == "stale_genie":
        examples[-1]["sql"] = ["SELECT * FROM `workspace`.`retail_gold`.`daily_sales_summary`"]
    elif fault == "missing_genie":
        examples.pop()
    elif fault == "stream_filter":
        datasets["live_sales_minute"]["queryLines"].append(" WHERE channel='Store'")
    else:
        sql = datasets["customer_360"]["queryLines"][0]
        datasets["customer_360"]["queryLines"][0] = sql.replace(" WHERE EXISTS", " JOIN other USING(customer_id) WHERE EXISTS")
    with pytest.raises(ValueError):
        consumers.render_consumer_artifacts(dashboard, genie, money, stream)
