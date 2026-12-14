"""Optional local Spark execution; this does not certify native Databricks/Delta."""

import ast
from pathlib import Path
import runpy
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark", reason="Optional generated-data Spark tests require PySpark")
from pyspark.sql import SparkSession

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]").appName("retail-generated-audit")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .getOrCreate())
    yield session
    session.stop()


def test_actual_daily_gold_sql_excludes_cancellations_and_keeps_refunds(spark):
    tree = ast.parse((NOTEBOOKS / "02_silver_gold_pipeline.py").read_text())
    call = next(node.value for node in tree.body if isinstance(node, ast.Expr)
                and isinstance(node.value, ast.Call)
                and getattr(node.value.func, "id", None) == "publish"
                and isinstance(node.value.args[0], ast.Constant)
                and node.value.args[0].value == "retail_gold.daily_sales_summary")
    sql = eval(compile(ast.Expression(call.args[2]), "<daily-gold-sql>", "eval"),
               {"CAT": "fixture", "affected": lambda _: "true"})
    sql = sql.replace("fixture.retail_silver.fact_orders", "audit_orders")
    spark.createDataFrame([
        ("completed", "customer-1", "2026-12-14", "web", "Completed", 10.0, 1.0, 9.0),
        ("cancelled", "customer-2", "2026-12-14", "web", "Cancelled", 7.0, 0.0, 0.0),
        ("returned", "customer-3", "2026-12-14", "web", "Returned", 9.0, 1.0, 5.0),
    ], "order_id string, customer_id string, order_date string, channel string, order_status string, "
       "order_total double, discount_amount double, net_revenue double").createOrReplaceTempView("audit_orders")
    row = spark.sql(sql).first().asDict()
    assert row["order_attempts"] == 3 and row["total_orders"] == 2
    assert row["total_revenue"] == 14.0 and row["avg_order_value"] == 7.0
    assert row["total_discounts"] == 2.0 and row["cancelled_orders"] == 1


def test_published_frame_is_materialized_before_source_changes(spark):
    helper = runpy.run_path(str(NOTEBOOKS / "retail_publication.py"))["published_frame"]
    marker = SimpleNamespace(publication_id="synthetic-publication", status="PUBLISHED")
    helper.__globals__["read_publication"] = lambda *_: marker
    spark.createDataFrame([(1,)], "value int").createOrReplaceTempView("audit_display_source")
    frame = helper(spark, "fixture.retail_monitoring.curation_publication", "SELECT * FROM audit_display_source")
    spark.createDataFrame([(2,)], "value int").createOrReplaceTempView("audit_display_source")
    assert [row.value for row in frame.collect()] == [1]
    assert [row.value for row in spark.table("audit_display_source").collect()] == [2]
