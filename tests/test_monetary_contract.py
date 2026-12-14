"""Exact Decimal policy and default-path safety; no native runtime claims."""

import ast
from datetime import date
from decimal import Decimal
from pathlib import Path
import sys
import runpy
import json
import subprocess
from types import SimpleNamespace
from unittest.mock import patch
import hashlib
import unittest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
sys.path.insert(0, str(NOTEBOOKS))
from retail_monetary_contract import (
    AGGREGATE_SQL_TYPE, AMOUNT_SQL_TYPE, MAX_AMOUNT, SOURCE_GROSS_ENVELOPE,
    SOURCE_PAYABLE_ENVELOPE, decimal_zero_sql, money_from_observed, money_sql,
)
from retail_money_migration import SOURCE_KEYS, OUTPUT_KEYS, OUTPUT_MONEY, build_candidate, candidate_queries, prepare_money_candidate, run_money_dry_run


class MonetaryContractTests(unittest.TestCase):
    def test_source_envelope_and_explicit_types(self):
        self.assertEqual(SOURCE_GROSS_ENVELOPE, Decimal(75000) * 10 * Decimal("999.99"))
        self.assertEqual(SOURCE_PAYABLE_ENVELOPE, SOURCE_GROSS_ENVELOPE * Decimal("1.08"))
        self.assertLess(SOURCE_PAYABLE_ENVELOPE, MAX_AMOUNT)
        self.assertEqual(AMOUNT_SQL_TYPE, "DECIMAL(12,2)")
        self.assertEqual(AGGREGATE_SQL_TYPE, "DECIMAL(22,2)")

    def test_observed_decimal_rounds_half_up(self):
        for observed, expected in (("1.005", "1.01"), ("2.675", "2.68"),
                                   (0.1 + 0.2, "0.30"), ("9999999999.994", "9999999999.99"),
                                   ("1.0e-18", "0.00"), ("1.23456789012345678900", "1.23")):
            with self.subTest(observed=observed):
                self.assertEqual(money_from_observed(observed), Decimal(expected))

    def test_invalid_inputs_fail_closed(self):
        for value in (None, True, "", "NaN", "Infinity", "-Infinity", "-0.001", "-1",
                      "9999999999.995", "1e100", "1.0049999999999999999", "1_000", ".5"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError): money_from_observed(value)
        with self.assertRaises(ValueError): money_from_observed("0.004", positive=True)

    def test_effective_scale_is_checked_before_context_rounding(self):
        for value in ("0.004" + "9" * 80, "0.005" + "0" * 80 + "1", "1000e-22"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "exceeds 18 fractional digits"):
                    money_from_observed(value)

    def test_exact_scale_check_preserves_trailing_zeroes_and_zero(self):
        for value, expected in (("1.23" + "0" * 100, "1.23"),
                                ("1.234567890123456789" + "0" * 100, "1.23"),
                                ("0." + "0" * 100, "0.00"), ("0e-1000", "0.00"),
                                ("1000e-20", "0.00"), ("1000e-21", "0.00")):
            with self.subTest(value=value):
                self.assertEqual(money_from_observed(value), Decimal(expected))

    def test_external_column_injection_is_rejected(self):
        for value in ("x); DROP TABLE data", "x + y", "`x`", "a.b.c", "1"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError): money_sql(value)
        self.assertIn("TRY_CAST", money_sql("o.order_total"))
        self.assertIn(AGGREGATE_SQL_TYPE, decimal_zero_sql(True))

    def test_all_monotary_outputs_are_versioned_and_fixed_date(self):
        names = [*("bronze_" + name for name in SOURCE_KEYS), *OUTPUT_KEYS]
        views = {name: "fixture_" + name for name in names}
        queries = candidate_queries(views, date(2026, 12, 14))
        self.assertEqual(set(queries), set(OUTPUT_MONEY))
        self.assertEqual(len(queries), 12)
        combined = "\n".join(queries.values()).lower()
        self.assertNotIn(" as double", combined)
        self.assertNotIn("current_date", combined)
        self.assertNotIn("create table", combined)
        self.assertNotIn("merge into", combined)
        with self.assertRaises(ValueError): candidate_queries(views, "2026-12-14")

    def test_dry_run_exits_before_existing_publication_and_writes(self):
        source = (NOTEBOOKS / "02_silver_gold_pipeline.py").read_text()
        tree = ast.parse(source, feature_version=(3, 11))
        branch = next(node for node in tree.body if isinstance(node, ast.If)
                      and ast.unparse(node.test) == "money_migration_mode == 'dry_run'")
        self.assertEqual(ast.unparse(branch.body[-1].value.func), "dbutils.notebook.exit")
        publication = next(node for node in ast.walk(tree) if isinstance(node, ast.Call)
                           and isinstance(node.func, ast.Name) and node.func.id == "begin_publication")
        self.assertLess(branch.end_lineno, publication.lineno)
        self.assertIn('"off", ["off", "dry_run"]', source)
        # Existing publication, curation revision and scheduled parameters remain
        # unchanged; the optional branch only reads and returns a receipt.
        self.assertIn('CURATION_VERSION = "retail-curation-v4"', source)
        for path in ("retail_money_migration.py", "retail_monetary_contract.py"):
            ast.parse((NOTEBOOKS / path).read_text(), feature_version=(3, 11))

    def test_python_readers_preserve_large_cents_and_nulls(self):
        contract = runpy.run_path(str(NOTEBOOKS / "retail_agent_contract.py"))
        value = Decimal("9007199254740993.01")
        self.assertEqual(contract["numeric_metric"]("total_revenue", value), value)
        self.assertEqual(contract["format_money"](value), "$9,007,199,254,740,993.01")
        self.assertEqual(contract["format_money"](None), "unavailable")
        self.assertEqual(contract["format_money"](Decimal("1.005")), "$1.01")
        self.assertIsNone(contract["numeric_metric"]("total_revenue", Decimal("NaN")))
        self.assertIsNone(contract["numeric_metric"]("total_revenue", Decimal("-1")))
        source = (NOTEBOOKS / "AGENT_CHAT.py").read_text()
        self.assertNotIn("float(r.total_revenue)", source)
        self.assertNotIn("float(r.avg_order_value)", source)
        source = (NOTEBOOKS / "RESULTS_DASHBOARD.py").read_text()
        self.assertNotIn("CAST(total_revenue AS DOUBLE)", source)
        self.assertNotIn("CAST(avg_order_value AS DOUBLE)", source)

    def test_empty_executive_snapshot_renders_unknown_money_and_order_sums(self):
        contract = runpy.run_path(str(NOTEBOOKS / "retail_agent_contract.py"))
        tree = ast.parse((NOTEBOOKS / "AGENT_CHAT.py").read_text())
        node = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "get_executive_kpi")
        row = SimpleNamespace(total_customers=0, active_customers=0, total_orders=None, order_attempts=None,
                              total_revenue=None, avg_order_value=None, total_returns=0, active_products=0, open_tickets=0)
        scope = {"CAT": "fixture", "format_money": contract["format_money"],
                 "spark": SimpleNamespace(sql=lambda *_: SimpleNamespace(collect=lambda: [row]))}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "<executive-reader>", "exec"), scope)
        rendered = scope["get_executive_kpi"]()
        self.assertIn("| Recognized Orders | unavailable |", rendered)
        self.assertIn("| Order Attempts | unavailable |", rendered)
        self.assertIn("| Total Revenue | unavailable |", rendered)
        self.assertIn("| Avg Order Value | unavailable |", rendered)

    def test_partial_publication_never_starts_historical_comparison(self):
        with patch("retail_publication.read_publication", return_value=SimpleNamespace(status="TRANSFORMING")):
            with self.assertRaisesRegex(RuntimeError, "completed legacy publication"):
                run_money_dry_run(SimpleNamespace(conf=SimpleNamespace(get=lambda _: "UTC")),
                                  "workspace", date(2026, 12, 14))

    def test_preparation_refuses_modified_receipt_runtime_code_or_versions(self):
        paths = [NOTEBOOKS / name for name in ("retail_money_migration.py", "retail_monetary_contract.py",
                                             "retail_candidate_materialization.py")]
        identity = {"table": "workspace.retail_bronze.orders", "table_id": "fixture-table", "version": 1}
        keys = {*("bronze_" + name for name in SOURCE_KEYS), *OUTPUT_KEYS, "manifest", "publication"}
        receipt = {"contract": "retail-usd-decimal-v2", "status": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL",
                   "spark_version": "fixture", "sources": {key: identity for key in keys},
                   "module_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}}
        def sign(value):
            return {**value, "receipt_sha256": hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}
        spark = SimpleNamespace(version="fixture")
        with self.assertRaisesRegex(RuntimeError, "modified"):
            prepare_money_candidate(spark, {**sign(receipt), "as_of_date": "changed"}, "retail_demo_candidate_money")
        with self.assertRaisesRegex(RuntimeError, "contract/runtime"):
            prepare_money_candidate(SimpleNamespace(version="other"), sign(receipt), "retail_demo_candidate_money")
        with self.assertRaisesRegex(RuntimeError, "implementation changed"):
            prepare_money_candidate(spark, sign({**receipt, "module_sha256": {}}), "retail_demo_candidate_money")
        for changed in ({**identity, "version": 2}, {**identity, "table_id": "recreated-table"}):
            with patch("retail_money_migration._delta_identity", return_value=changed):
                with self.assertRaisesRegex(RuntimeError, "identity/version changed"):
                    prepare_money_candidate(spark, sign(receipt), "retail_demo_candidate_money")

    def test_deferred_sql_views_survive_actions_and_cleanup_on_success_and_failure(self):
        # Simulate Connect's documented execution-time SQL resolution. This is
        # a lifecycle regression, not evidence of a native Connect execution.
        views = {"unrelated_existing_view"}
        dropped = []
        class Frame:
            def __init__(self, dependencies=()):
                self.dependencies = set(dependencies)
                self.schema = {key: SimpleNamespace(dataType="string") for key in
                               ("product_id", "category_id", "customer_id", "store_id", "order_id")}
            def createTempView(self, name):
                if name in views: raise RuntimeError("view already exists")
                views.add(name)
            def collect(self):
                if not self.dependencies <= views: raise RuntimeError("deferred view is missing")
                return []
            def __getitem__(self, name): return name
            def select(self, *args): return self
            def join(self, *args): return self
            def limit(self, *args): return self
            def count(self): return 0
        def drop(name):
            dropped.append(name)
            views.remove(name)
        spark = SimpleNamespace(sql=lambda _: Frame(views), catalog=SimpleNamespace(dropTempView=drop))
        sources = {name: Frame() for name in SOURCE_KEYS}
        with patch("retail_money_migration.profile_and_project", side_effect=lambda frame, _: (frame, {})):
            with build_candidate(spark, sources, date(2026,12,14), "e" * 32) as (outputs, _):
                for frame in outputs.values(): frame.collect()
                deferred = outputs["executive_kpi"]
                self.assertEqual(len(views), 24)  # 11 source +12 output +1 unrelated
            self.assertEqual(views, {"unrelated_existing_view"})
            self.assertEqual(len(dropped), 23)
            with self.assertRaisesRegex(RuntimeError, "deferred view is missing"):
                deferred.collect()
            with self.assertRaisesRegex(RuntimeError, "candidate operation failed"):
                with build_candidate(spark, sources, date(2026,12,14), "f" * 32) as (outputs, _):
                    outputs["executive_kpi"].collect()
                    raise RuntimeError("candidate operation failed")
            self.assertEqual(views, {"unrelated_existing_view"})
            self.assertEqual(len(dropped), 46)

    def test_browser_currency_uses_exact_integer_cents(self):
        app_tree = ast.parse((NOTEBOOKS.parent / "extensions/app/app.py").read_text())
        html = next(ast.literal_eval(node.value) for node in app_tree.body if isinstance(node, ast.Assign)
                    and any(isinstance(target, ast.Name) and target.id == "HTML" for target in node.targets))
        function = html.split("function displayMoney(value) {", 1)[1].split("function card(", 1)[0]
        javascript = "function displayMoney(value) {" + function
        cases = ["9007199254740993.01", "99999999999999999999.99", "1.005", "-1.005",
                 "5e-3", "1e-4", "NaN", "", None, "1e30"]
        javascript += "\nconsole.log(JSON.stringify(" + json.dumps(cases) + ".map(v => displayValue(v, '$'))));"
        result = subprocess.run(["node", "-e", javascript], check=True, text=True, capture_output=True)
        self.assertEqual(json.loads(result.stdout), ["$9,007,199,254,740,993.01", "$99,999,999,999,999,999,999.99",
                         "$1.01", "$-1.01", "$0.01", "$0", "Unavailable", "Unavailable", "Unavailable", "Unavailable"])


if __name__ == "__main__": unittest.main()
