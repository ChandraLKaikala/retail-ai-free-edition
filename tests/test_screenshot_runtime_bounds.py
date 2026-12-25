"""Screenshot source safety contracts (offline)."""
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]
NB = ROOT / "RetailAI_EndToEnd_Lakehouse"

def test_setup_requires_utc_before_schema_creation_and_logs_optional_failure():
    source = (NB / "00_setup.py").read_text(encoding="utf-8")
    assert source.index('spark.conf.set("spark.sql.session.timeZone", "UTC")') < source.index("CREATE SCHEMA")
    assert 'spark.conf.get("spark.sql.session.timeZone") != "UTC"' in source
    assert "Optional Spark configuration {key} unavailable" in source

def test_initial_financial_rows_are_bounded():
    source = (NB / "01_bronze_ingestion.py").read_text(encoding="utf-8")
    assert ".limit(len(OIDS) + 1).collect()" in source
    assert "set(ORDER_PAYABLES) != set(OIDS)" in source
    assert "ORDER_FINANCIALS =" not in source

def test_catchup_returns_bounded_dates_not_entire_manifest():
    source = (NB / "01_bronze_ingestion.py").read_text(encoding="utf-8")
    assert "ORDER BY business_date LIMIT {MAX_DAILY_BATCHES}" in source
    assert "Catch-up calendar exceeds" in source

def test_dev_catalog_is_not_adopted_catalog():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert bundle["targets"]["dev"]["variables"]["target_catalog"] == "retail_demo_dev"
    assert bundle["variables"]["target_catalog"]["default"] == "workspace"

def test_genai_runs_fresh_and_preserves_total_budget():
    source = (NB / "05_genai_agent.py").read_text(encoding="utf-8")
    assert "evaluation_manifest" not in source
    assert "dbutils.notebook.exit" not in source
    assert "getContext().notebookPath()" not in source
    assert "documents.corpus_characters > 10_000_000" in source

def test_model_recovery_paginates_and_bounds_before_registration():
    import ast
    import re
    from types import SimpleNamespace
    from unittest.mock import Mock
    import pytest
    source = (NB / "04_ml_training.py").read_text(encoding="utf-8")
    fn = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "verified_version")
    class Page(list):
        def __init__(self, rows, token):
            super().__init__(rows)
            self.token = token
    version = SimpleNamespace(name="demo.retail_ml.churn_model", version="1", run_id="abc", status="READY")
    registry = Mock()
    registry.search_model_versions.side_effect = [Page([version], "next"), Page([], "next")]
    mlflow = Mock()
    scope = {"registry": registry, "mlflow": mlflow, "ML": "demo.retail_ml", "MlflowException": RuntimeError, "re": re}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<registry>", "exec"), scope)
    with pytest.raises(RuntimeError, match="pagination token"):
        scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    mlflow.register_model.assert_not_called()
    assert registry.search_model_versions.call_args_list[1].kwargs["page_token"] == "next"

def test_stream_missing_dates_are_limited_before_driver_collection():
    source = (NB / "06_realtime_streaming.py").read_text(encoding="utf-8")
    assert "LEFT ANTI JOIN landed" in source
    assert "ORDER BY business_date LIMIT 7" in source
    assert "dbutils.fs.ls(INPUT_PATH)" not in source

def test_scheduled_business_date_is_utc_across_dst():
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    job = yaml.safe_load((ROOT / "resources/job.yml").read_text(encoding="utf-8"))["resources"]["jobs"]["retail_ai_e2e_job"]
    assert job["schedule"]["timezone_id"] == "America/Chicago"
    for month in (1, 7):
        local = datetime(2026, month, 10, 22, tzinfo=ZoneInfo("America/Chicago"))
        assert local.astimezone(timezone.utc).day == 11
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert tasks["bronze_ingestion"]["notebook_task"]["base_parameters"]["business_date"] == "{{job.start_time.iso_date}}"
    assert tasks["realtime_streaming"]["notebook_task"]["base_parameters"]["event_batch_id"] == "{{job.start_time.iso_date}}"

def test_app_deployment_requires_manual_opt_in():
    workflow = yaml.load((ROOT / ".github/workflows/static-checks.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
    assert workflow["on"]["workflow_dispatch"]["inputs"]["deploy_app"]["default"] == "false"
    step = workflow["jobs"]["deploy-databricks"]["steps"][-1]
    assert "workflow_dispatch" in step["env"]["DEPLOY_OPTIONAL_APP"]
    assert step["run"].index('if [[ "$DEPLOY_OPTIONAL_APP" != true ]]') < step["run"].index("db_cli apps start")
