"""Static contract tests for RetailAI Free Edition.

No live Spark session is required: every check reads files from the repo
and parses them (Python AST, YAML, JSON). Mirrors the approach of
JohnSnowDatabricks tests/test_contract.py.

A missing file is never a silent pass:
- Core bundle files (notebooks, databricks.yml, resources/job.yml,
  resources/pipeline.yml, 04/05 notebooks) fail with a message naming the
  file that is absent, because the upgrade is pushed as one bundle.
- The AI/BI dashboard (dashboards/retail_gold_explorer.lvdash.json) is
  drafted by a parallel workstream, so its tests SKIP with an explicit
  reason when the file is not present yet; the skip is visible in the
  pytest summary instead of counting as a pass.
"""

import ast
import runpy
import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
NB_DIR = ROOT / "RetailAI_EndToEnd_Lakehouse"
DASHBOARD = ROOT / "dashboards" / "retail_gold_explorer.lvdash.json"

NOTEBOOKS = [
    "00_setup.py",
    "01_bronze_ingestion.py",
    "02_silver_gold_pipeline.py",
    "03_data_quality_checks.py",
    "04_ml_training.py",
    "05_genai_agent.py",
    "06B_lakeflow_pipeline_source.py",
    "06_realtime_streaming.py",
    "07_runtime_validation.py",
    "08_DAB_DEPLOYMENT_GUIDE.py",
    "09_maintenance.py",
    "AGENT_CHAT.py",
    "RESULTS_DASHBOARD.py",
]

# Short task ids for the E2E job, in run order. 00 keeps its full stem;
# the other notebooks are identified by their leading number so the test
# does not depend on the sibling draft's exact notebook filename suffixes.
EXPECTED_JOB_TASKS = ["00_setup", "01", "02", "03", "04", "06", "07", "09"]

# The daily task keys, in run order.
EXPECTED_JOB_TASK_KEYS = [
    "setup",
    "bronze_ingestion",
    "silver_gold_pipeline",
    "data_quality_checks",
    "ml_training",
    "realtime_streaming",
    "runtime_validation",
    "maintenance",
]

# Rules whose check_expression was null-unsafe NOT IN (SELECT ...) and
# must now use NOT EXISTS (2026-12-09 fix).
NOT_EXISTS_RULES = ["QR005", "QR011", "QR015", "QR017", "QR018", "QR021"]
# Rules whose NOT IN is against a literal value list: safe, must stay.
LITERAL_NOT_IN_RULES = ["QR019", "QR020", "QR022", "QR023"]


def read_notebook(name):
    path = NB_DIR / name
    assert path.is_file(), f"Missing notebook: {path} (expected in repo)"
    return path.read_text(encoding="utf-8")


def load_yaml(path):
    assert path.is_file(), f"Missing YAML file: {path} (expected in repo)"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def rule_line(source, rule_id):
    """The single source line defining one quality rule, e.g. ("QR005", ...)."""
    for line in source.splitlines():
        if f'"{rule_id}"' in line:
            return line
    raise AssertionError(f"{rule_id} not found in 00_setup.py")


def short_task_id(notebook_path):
    """'01_bronze_ingestion.py' -> '01'; '00_setup.py' -> '00_setup'."""
    stem = Path(str(notebook_path).split("/")[-1]).stem
    if stem == "00_setup":
        return stem
    match = re.match(r"^(\d{2})_", stem)
    return match.group(1) if match else stem


def walk_keys(node):
    """Yield every mapping key anywhere inside a parsed YAML document."""
    if isinstance(node, dict):
        for key, value in node.items():
            yield key
            yield from walk_keys(value)
    elif isinstance(node, list):
        for item in node:
            yield from walk_keys(item)


def assert_no_cluster_config(doc, where):
    bad = [k for k in walk_keys(doc) if "cluster" in str(k).lower()]
    assert not bad, (
        f"{where} must be serverless (Free Edition): cluster config found: "
        f"{sorted(set(bad))}"
    )


# ---------------------------------------------------------------- notebooks

def test_notebooks_exist_parse_and_have_cells():
    for name in NOTEBOOKS:
        source = read_notebook(name)
        path = NB_DIR / name
        assert source.startswith("# Databricks notebook source"), (
            f"{name} is not a Databricks source-format notebook"
        )
        assert "# COMMAND ----------" in source, f"{name} has no notebook cells"
        ast.parse(source, filename=str(path))


# ------------------------------------------------------- bundle / job / DAB

def test_bundle_and_job_contract():
    bundle = load_yaml(ROOT / "databricks.yml")
    assert isinstance(bundle.get("bundle"), dict), "databricks.yml: missing bundle:"
    assert bundle["bundle"].get("name"), "databricks.yml: bundle.name is empty"
    assert isinstance(bundle.get("targets"), dict) and bundle["targets"], (
        "databricks.yml: missing targets:"
    )

    job_doc = load_yaml(ROOT / "resources" / "job.yml")
    assert_no_cluster_config(job_doc, "resources/job.yml")
    jobs = job_doc.get("resources", {}).get("jobs", {})
    assert isinstance(jobs, dict) and jobs, "resources/job.yml: no resources.jobs:"

    # No job may run 06B as a normal notebook task: it is Lakeflow pipeline
    # source only (it imports pyspark.pipelines, pipeline context only).
    for job_name, job in jobs.items():
        for task in job.get("tasks", []):
            task_key = str(task.get("task_key", ""))
            notebook_path = str(
                (task.get("notebook_task") or {}).get("notebook_path", "")
            )
            assert "06B" not in task_key and "06B" not in notebook_path, (
                f"job {job_name!r}: 06B_lakeflow_pipeline_source must not run "
                f"as a normal notebook task (task_key={task_key!r})"
            )

    # Exactly one job must run the E2E sequence, in order.
    matching = []
    for job_name, job in jobs.items():
        tasks = job.get("tasks", [])
        ids = [
            short_task_id((t.get("notebook_task") or {}).get("notebook_path", ""))
            for t in tasks if "notebook_task" in t
        ]
        if ids == EXPECTED_JOB_TASKS:
            matching.append(job_name)
            for task in tasks:
                if "pipeline_task" in task:
                    continue
                assert "notebook_task" in task, (
                    f"job {job_name!r}: task {task.get('task_key')!r} "
                    "has no notebook_task"
                )
                stem = Path(
                    str(task["notebook_task"]["notebook_path"]).split("/")[-1]
                ).stem
                assert (NB_DIR / f"{stem}.py").is_file(), (
                    f"job {job_name!r}: notebook_task points at missing file "
                    f"{task['notebook_task']['notebook_path']!r}"
                )
            if "max_concurrent_runs" in job:
                assert job["max_concurrent_runs"] == 1, (
                    f"job {job_name!r}: Free Edition E2E job runs sequentially; "
                    f"max_concurrent_runs must be 1, found "
                    f"{job['max_concurrent_runs']!r}"
                )
    assert len(matching) == 1, (
        "resources/job.yml: expected exactly one job whose notebook tasks are "
        f"{EXPECTED_JOB_TASKS} in order; found {matching or 'none'}"
    )


def test_ml_training_uses_pinned_sdk_artifact_upload_environment():
    job = load_yaml(ROOT / "resources" / "job.yml")["resources"]["jobs"]["retail_ai_e2e_job"]
    training = next(task for task in job["tasks"] if task["task_key"] == "ml_training")
    environment = next(
        env["spec"] for env in job["environments"]
        if env["environment_key"] == training["environment_key"]
    )
    dependencies = set(environment["dependencies"])
    assert "mlflow-skinny==2.22.4" in dependencies
    assert "databricks-sdk==0.174.0" in dependencies


def test_runtime_validation_detects_missing_extra_and_duplicate_keys(monkeypatch):
    monkeypatch.syspath_prepend(str(NB_DIR))
    source = read_notebook("07_runtime_validation.py")
    tree = ast.parse(source)
    queries = next(n for n in tree.body if isinstance(n, ast.Assign)
                   and any(isinstance(x, ast.Name) and x.id == "queries" for x in n.targets))
    scope = {"CAT": "workspace"}
    date_queries = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))["required_business_date_queries"]
    scope["reviewed_date_queries"] = date_queries(scope["CAT"])
    scope["invalid_forecast_evidence"] = runpy.run_path(str(NB_DIR / "retail_demand_forecast.py"))["invalid_forecast_evidence"]
    exec(compile(ast.Module(body=[queries], type_ignores=[]), "<runtime queries>", "exec"), scope)
    checks = {name: (sql, expected) for name, sql, expected in scope["queries"]}
    for name in ("silver_bronze_order_reconciliation", "gold_silver_customer_reconciliation",
                 "ml_missing_customers", "ml_unexpected_customers"):
        assert "LEFT ANTI JOIN" in checks[name][0] and checks[name][1] == 0
    for name in ("duplicate_silver_order_keys", "duplicate_gold_customer_keys", "duplicate_ml_customer_keys"):
        assert "COUNT(*)-COUNT(DISTINCT" in checks[name][0]
    assert "NOT BETWEEN 0 AND 1" in checks["null_churn_predictions"][0]
    assert "customers>0 and customers==scored" in source


def test_bundle_file_paths_resolve_like_the_validator():
    """Every bundle file reference must resolve the way DAB validates it.

    Live failure 2026-12-09 (free target):
    "Error: notebook resources/RetailAI_EndToEnd_Lakehouse/
    01_bronze_ingestion.py not found". The DAB validator resolves a
    notebook/library path relative to the YAML file that declares it
    (resources/), NOT relative to the bundle root. A path written as
    "RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py" in
    resources/job.yml therefore looks for
    resources/RetailAI_EndToEnd_Lakehouse/01_bronze_ingestion.py, which
    does not exist. The fix — same pattern as JohnSnowDatabricks
    resources/job.yml (../src/...) — is to write the paths as
    "../RetailAI_EndToEnd_Lakehouse/<notebook>.py".

    This test resolves every notebook_task notebook_path in
    resources/job.yml and every notebook library path in
    resources/pipeline.yml exactly that way (from resources/) and
    requires the target to be a real file inside the repo, and also
    requires the bundle-root-relative form of the path to exist.
    """
    resources_dir = ROOT / "resources"

    def check_declared_path(declared, where):
        # A declared path must escape resources/ with ../ (or be an
        # absolute workspace path); a bare repo-relative path would be
        # resolved under resources/ by the validator and fail.
        assert declared.startswith("../") or declared.startswith("/Workspace/"), (
            f"{where}: path {declared!r} must start with '../' (resolved "
            "from resources/, like JohnSnow's ../src/...) — a bare "
            "repo-relative path makes bundle validate look under "
            "resources/ and fail"
        )
        # Resolve exactly as the validator does: from the declaring file.
        resolved = (resources_dir / declared).resolve()
        assert resolved.is_file(), (
            f"{where}: path {declared!r} resolves (from resources/) to "
            f"{resolved}, which is not a file"
        )
        # The resolved file must live inside this repo, never under
        # resources/ (the original bug) and never outside the repo.
        assert str(resolved).startswith(str(ROOT.resolve())), (
            f"{where}: path {declared!r} resolves outside the repo: {resolved}"
        )
        assert "resources" not in resolved.relative_to(ROOT.resolve()).parts, (
            f"{where}: path {declared!r} resolves under resources/ "
            f"({resolved}) — the file must live at the bundle root"
        )
        # The bundle-root-relative form must exist too.
        root_relative = declared[3:] if declared.startswith("../") else declared
        assert (ROOT / root_relative).is_file(), (
            f"{where}: bundle-root-relative path {root_relative!r} "
            "does not exist"
        )

    job_doc = load_yaml(resources_dir / "job.yml")
    jobs = job_doc.get("resources", {}).get("jobs", {})
    notebook_paths = []
    for job_name, job in jobs.items():
        for task in job.get("tasks", []):
            declared = (task.get("notebook_task") or {}).get("notebook_path")
            if declared:
                notebook_paths.append((job_name, task.get("task_key"), declared))
                check_declared_path(
                    declared,
                    f"resources/job.yml job {job_name!r} task "
                    f"{task.get('task_key')!r}",
                )
    assert len(notebook_paths) == len(EXPECTED_JOB_TASKS), (
        "resources/job.yml: expected all daily notebook_task paths; "
        f"found {len(notebook_paths)}: {notebook_paths}"
    )

    pipe_doc = load_yaml(resources_dir / "pipeline.yml")
    pipelines = pipe_doc.get("resources", {}).get("pipelines", {})
    library_paths = []
    for pipe_name, pipe in pipelines.items():
        for library in pipe.get("libraries", []):
            declared = (library.get("notebook") or {}).get("path")
            if declared:
                library_paths.append((pipe_name, declared))
                check_declared_path(
                    declared,
                    f"resources/pipeline.yml pipeline {pipe_name!r}",
                )
    assert len(library_paths) == 1, (
        "resources/pipeline.yml: expected exactly 1 notebook library "
        f"(06B source); found {library_paths}"
    )


def test_pipeline_yml_declares_one_serverless_lakeflow_pipeline():
    pipe_doc = load_yaml(ROOT / "resources" / "pipeline.yml")
    assert_no_cluster_config(pipe_doc, "resources/pipeline.yml")
    pipelines = pipe_doc.get("resources", {}).get("pipelines", {})
    assert isinstance(pipelines, dict) and pipelines, (
        "resources/pipeline.yml: no resources.pipelines:"
    )
    # Free Edition: 1 active Lakeflow pipeline per pipeline type.
    assert len(pipelines) == 1, (
        "resources/pipeline.yml: Free Edition allows 1 active Lakeflow "
        f"pipeline per type; found {len(pipelines)}: {sorted(pipelines)}"
    )
    for pipe_name, pipe in pipelines.items():
        text = json.dumps(pipe, default=str)
        assert "06B_lakeflow_pipeline_source" in text, (
            f"pipeline {pipe_name!r}: must use "
            "06B_lakeflow_pipeline_source as its source"
        )


# ------------------------------------------------------------ DQ NOT EXISTS

def test_reviewed_retail_validity_rules_reject_nulls_and_preserve_migration_sources():
    import runpy
    import sqlite3
    policy = runpy.run_path(str(ROOT / "RetailAI_EndToEnd_Lakehouse/retail_quality_policy.py"))
    rules = {row[0]: row for row in policy["reviewed_rules"]("workspace")}
    previous = policy["previous_rules"]("workspace")
    fixtures = {
        "QR006": ("orders", "order_total", "REAL", (None, -1, 10), 2),
        "QR008": ("order_items", "quantity", "INTEGER", (None, 0, 2), 2),
        "QR014": ("inventory_events", "quantity", "INTEGER", (None, 0, -2), 2),
        "QR019": ("customers", "customer_segment", "TEXT", (None, "invalid", "VIP"), 2),
        "QR020": ("orders", "status", "TEXT", (None, "invalid", "Completed"), 2),
        "QR024": ("customers", "country", "TEXT", (None, "USA", "US"), 2),
    }
    for rule, (table, column, kind, values, expected) in fixtures.items():
        with sqlite3.connect(":memory:") as db:
            db.execute(f"CREATE TABLE {table} ({column} {kind})")
            db.executemany(f"INSERT INTO {table} VALUES (?)", [(value,) for value in values])
            query = rules[rule][8].replace("workspace.retail_bronze.", "")
            assert db.execute(query).fetchone()[0] == expected
        assert previous[rule] != rules[rule][8]
        assert "IS NULL" not in previous[rule]


def test_quality_rules_use_null_safe_not_exists():
    source = read_notebook("retail_quality_policy.py")
    found = set(re.findall(r'"(QR\d{3})"', source))
    expected = {f"QR{i:03d}" for i in range(1, 41)}
    assert found == expected, (
        f"Quality policy must define exactly QR001-QR040; missing: "
        f"{sorted(expected - found)}, unexpected: {sorted(found - expected)}"
    )

    # No null-unsafe NOT IN (SELECT ...) anywhere in the file. Comment-only
    # lines are ignored: prose may describe the old pattern, but no executed
    # check_expression may use it.
    code_lines = [
        line for line in source.splitlines()
        if not line.strip().startswith("#")
    ]
    assert not re.search(
        r"NOT\s+IN\s*\(\s*SELECT", "\n".join(code_lines), re.IGNORECASE
    ), (
        "Quality policy still contains null-unsafe 'NOT IN (SELECT ...)' — "
        "use NOT EXISTS so a NULL in the subquery cannot hide orphan rows"
    )
    for rule_id in NOT_EXISTS_RULES:
        line = rule_line(source, rule_id)
        assert "NOT EXISTS" in line, (
            f"{rule_id} must use NOT EXISTS (null-safe referential check); "
            f"found: {line.strip()[:160]}"
        )

    # NOT IN against literal value lists is safe and must be untouched:
    # a literal list follows the opening paren, never a SELECT subquery.
    for rule_id in LITERAL_NOT_IN_RULES:
        line = rule_line(source, rule_id)
        assert "NOT IN (" in line and not re.search(
            r"NOT\s+IN\s*\(\s*SELECT", line, re.IGNORECASE
        ), (
            f"{rule_id} must keep its NOT IN literal-list check; "
            f"found: {line.strip()[:160]}"
        )


# ------------------------------------------------- serverless / storage guards

def test_notebooks_avoid_unsupported_spark_cache_ops():
    # Databricks serverless rejects Spark .cache()/.persist()/.unpersist().
    # Detection walks the AST so comments/docs that merely mention the APIs
    # (e.g. 03_data_quality_checks.py "# Cache dataset counts ...") do not
    # trigger the check.
    for name in NOTEBOOKS:
        source = read_notebook(name)
        for node in ast.walk(ast.parse(source)):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in ("cache", "persist", "unpersist")
            ):
                raise AssertionError(
                    f"{name} uses forbidden Spark cache op at line "
                    f"{node.lineno}: .{node.func.attr}()"
                )


def test_notebooks_use_no_dbfs_root_paths():
    # Free Edition storage is the Unity Catalog managed volume
    # (/Volumes/...); DBFS root must not appear in any notebook.
    for name in NOTEBOOKS:
        source = read_notebook(name)
        lowered = source.lower()
        assert "/dbfs" not in lowered and "dbfs:/" not in lowered, (
            f"{name} references a DBFS root path; use the Unity Catalog "
            "managed volume (/Volumes/...) instead"
        )


def test_managed_realtime_rejects_blank_keys_and_nonfinite_amounts():
    source = (NB_DIR / "06B_lakeflow_pipeline_source.py").read_text()
    for condition in ("length(trim(event_id)) > 0", "length(trim(order_id)) > 0",
                      "order_total < double('Infinity')", "discount_amount BETWEEN 0 AND order_total",
                      "tax_amount < double('Infinity')", "length(trim(status)) > 0",
                      "length(trim(source)) > 0"):
        assert condition in source


def test_streaming_uses_available_now_only():
    source = read_notebook("06_realtime_streaming.py")
    assert "AvailableNow" in source, (
        "06_realtime_streaming.py must use Trigger.AvailableNow()"
    )
    # Accept either the .trigger(availableNow=True) call used today or a
    # literal Trigger.AvailableNow() call.
    assert re.search(r"trigger\s*\(\s*availableNow\s*=\s*True", source) or (
        "Trigger.AvailableNow()" in source
    ), "06_realtime_streaming.py must trigger with AvailableNow"
    # Match only real trigger calls: the notebook's prose says it does NOT
    # use processingTime, so a raw substring ban would false-positive.
    assert not re.search(
        r"trigger\s*\([^)]*(processingTime|continuous)\s*=", source
    ), "06_realtime_streaming.py must not use a processingTime/continuous trigger"
    assert not re.search(
        r"Trigger\.(ProcessingTime|Continuous)", source
    ), "06_realtime_streaming.py must not use Trigger.ProcessingTime/Continuous"


# ---------------------------------------------------------------- dashboard

def load_dashboard():
    if not DASHBOARD.is_file():
        pytest.skip(
            f"Dashboard not present yet: {DASHBOARD} — drafted by a parallel "
            "workstream; re-run once it lands (this skip is not a pass)."
        )
    return json.loads(DASHBOARD.read_text(encoding="utf-8"))


def iter_widgets(dash):
    for page in dash.get("pages", []):
        for element in page.get("layout", []):
            yield element.get("widget", {})


def test_dashboard_datasets_are_sql_querylines_only():
    dash = load_dashboard()
    datasets = dash.get("datasets", [])
    assert datasets, "Dashboard declares no datasets"
    names = set()
    for dataset in datasets:
        name = dataset.get("name")
        assert name and isinstance(name, str), f"Dataset without a name: {dataset}"
        assert name not in names, f"Duplicate dashboard dataset name: {name!r}"
        names.add(name)
        query_lines = dataset.get("queryLines")
        assert isinstance(query_lines, list) and query_lines, (
            f"Dataset {name!r} must use SQL queryLines"
        )
        for line in query_lines:
            assert isinstance(line, str) and line.strip().upper().startswith(
                "SELECT"
            ), f"Dataset {name!r}: queryLines must be SELECT statements"
        # No config.source (Unity Catalog / legacy) datasets: SQL only.
        config = dataset.get("config", {})
        assert "source" not in config, (
            f"Dataset {name!r} uses config.source; use SQL queryLines only"
        )
        assert "source" not in dataset, (
            f"Dataset {name!r} has a top-level source; use SQL queryLines only"
        )


def test_dashboard_widget_references_resolve():
    dash = load_dashboard()
    names = {d.get("name") for d in dash.get("datasets", [])}
    assert names, "Dashboard declares no datasets"
    widget_names = set()
    referenced = set()
    seen_widget = False
    for widget in iter_widgets(dash):
        seen_widget = True
        name = widget.get("name")
        assert name, f"Widget without a name: {widget}"
        assert name not in widget_names, f"Duplicate widget name: {name!r}"
        widget_names.add(name)
        if "queries" not in widget:
            # Text widgets carry multilineTextboxSpec instead of queries.
            assert "multilineTextboxSpec" in widget, (
                f"Widget {name!r} has neither queries nor multilineTextboxSpec"
            )
            continue
        for query_entry in widget["queries"]:
            query = query_entry.get("query", {})
            dataset_name = query.get("datasetName")
            assert dataset_name in names, (
                f"Widget {name!r} references undeclared dataset "
                f"{dataset_name!r}; declared: {sorted(names)}"
            )
            referenced.add(dataset_name)
            fields = query.get("fields", [])
            assert fields, f"Widget {name!r} query on {dataset_name!r} has no fields"
            field_names = set()
            for field in fields:
                assert "name" in field or "expression" in field, (
                    f"Widget {name!r}: field without name/expression: {field}"
                )
                if "name" in field:
                    assert field["name"] not in field_names, (
                        f"Widget {name!r}: duplicate field {field['name']!r}"
                    )
                    field_names.add(field["name"])
            for encoding in (widget.get("spec", {}).get("encodings") or {}).values():
                if "fieldName" in encoding:
                    assert encoding["fieldName"] in field_names, (
                        f"Widget {name!r}: encoding references undeclared field "
                        f"{encoding['fieldName']!r}"
                    )
    assert seen_widget, "Dashboard has no widgets on any page"


def test_dashboard_datasets_are_all_referenced():
    dash = load_dashboard()
    names = {d.get("name") for d in dash.get("datasets", [])}
    referenced = {
        q.get("query", {}).get("datasetName")
        for w in iter_widgets(dash)
        for q in w.get("queries", [])
    }
    assert names - referenced == set(), (
        f"Dashboard datasets never used by a widget: {sorted(names - referenced)}"
    )


# ------------------------------------------------------------- ML / GenAI

def test_runtime_validation_checks_demand_coverage_and_support():
    source = (NB_DIR / "07_runtime_validation.py").read_text(encoding="utf-8")
    for name in ("forecast_duplicate_products", "forecast_missing_products",
                 "forecast_unexpected_products", "forecast_invalid_evaluation"):
        assert name in source
    assert "predicted_units IS NULL OR predicted_units < 0" in source
    assert "backtest_days <> 21" in source
    assert "holdout_days <> 7" in source


def test_ml_demand_forecast_is_a_baseline_not_a_forecast():
    source = read_notebook("04_ml_training.py")
    # The old wording presented the customer-id-ordered split as time-based.
    assert "Time-based split" not in source, (
        "04_ml_training.py must not claim a 'Time-based split': the split "
        "orders by customer_id as a proxy, it is not a time-based split"
    )
    lowered = source.lower()
    assert "demand_forecast" in lowered, (
        "04_ml_training.py must still produce the demand_forecast table"
    )
    windows = [
        lowered[max(0, m.start() - 3000): m.start() + 3000]
        for m in re.finditer("demand_forecast", lowered)
    ]
    assert any(
        "baseline" in window and "not a calibrated forecast" in window
        for window in windows
    ), (
        "04_ml_training.py must say near demand_forecast that the output is "
        "a 'baseline' and 'not a calibrated forecast'"
    )


def test_genai_uses_500_word_chunking():
    source = read_notebook("05_genai_agent.py")
    assert "document_chunks" in source, (
        "05_genai_agent.py must still write retail_genai.document_chunks"
    )
    assert "chunk_index" in source, (
        "05_genai_agent.py must number chunks with chunk_index (500-word "
        "chunking splits each document into several chunks)"
    )
    # Either an explicit "500-word"/"500 words" statement, or the literal 500
    # within 200 characters of a chunk reference (e.g. CHUNK_WORDS = 500).
    explicit = re.search(r"500\s*[- ]?words?\b", source, re.IGNORECASE)
    nearby = any(
        "500" in source[max(0, m.start() - 200): m.start() + 200]
        for m in re.finditer(r"chunk", source, re.IGNORECASE)
    )
    assert explicit or nearby, (
        "05_genai_agent.py must implement 500-word chunking: expected "
        "'500-word'/'500 words' or a 500 constant near the chunking logic"
    )


def test_e2e_job_runs_one_stream_and_finishes_with_maintenance():
    job = load_yaml(ROOT / "resources" / "job.yml")["resources"]["jobs"]["retail_ai_e2e_job"]
    tasks = job["tasks"]
    assert [task["task_key"] for task in tasks] == EXPECTED_JOB_TASK_KEYS
    assert not tasks[0].get("depends_on")
    for previous, task in zip(tasks, tasks[1:]):
        assert task["depends_on"] == [{"task_key": previous["task_key"]}]
    assert all("pipeline_task" not in task for task in tasks)
    assert job["timeout_seconds"] == 3600
    assert all(0 < task["timeout_seconds"] < job["timeout_seconds"] for task in tasks)
    parameters = {task["task_key"]: task["notebook_task"]["base_parameters"] for task in tasks}
    assert parameters["bronze_ingestion"]["business_date"] == "{{job.start_time.iso_date}}"
    assert parameters["realtime_streaming"]["event_batch_id"] == "{{job.start_time.iso_date}}"
    assert parameters["bronze_ingestion"]["catch_up"] == "true"
    assert parameters["realtime_streaming"]["recover_missing_dates"] == "true"
    target_job = load_yaml(ROOT / "databricks.yml")["targets"]["free"]["resources"]["jobs"]["retail_ai_e2e_job"]
    assert target_job["schedule"]["pause_status"] == "UNPAUSED"
    maintenance = tasks[-1]
    assert maintenance["task_key"] == "maintenance"
    assert (maintenance.get("notebook_task") or {}).get("notebook_path") == (
        "../RetailAI_EndToEnd_Lakehouse/09_maintenance.py"
    ), "maintenance task must run the 09_maintenance notebook"
    assert maintenance.get("max_retries") == 0, (
        "maintenance task must not retry (a retried VACUUM pass is not "
        "idempotent evidence); found "
        f"{maintenance.get('max_retries')!r}"
    )
    assert job.get("max_concurrent_runs") == 1, (
        "retail_ai_e2e_job must keep max_concurrent_runs 1; found "
        f"{job.get('max_concurrent_runs')!r}"
    )
    assert job.get("schedule", {}).get("pause_status") == "PAUSED", (
        "retail_ai_e2e_job schedule must stay PAUSED"
    )


def test_checkpoint_receipt_must_belong_to_expected_landing_root():
    import runpy
    import json
    policy = runpy.run_path(str(NB_DIR / "retail_stream_policy.py"))
    parent = "/Volumes/workspace/retail_monitoring/retail_ai_files/incoming_orders"
    parse = policy["processed_landing_files"]
    def log(path):
        return lambda _: "v1\n" + json.dumps({"path":path,"batchId":0})
    assert parse(0, ["0"], log("dbfs:" + parent + "/orders.json"), expected_parent=parent) == {"orders.json"}
    for path in ("dbfs:/other/orders.json", "dbfs:" + parent + "/nested/orders.json",
                 "dbfs:" + parent + "/../incoming_orders/orders.json"):
        with pytest.raises(ValueError,match="expected landing"):
            parse(0, ["0"], log(path), expected_parent=parent)


def test_manual_sql_omits_checkpoint_dependent_maintenance():
    sql = (ROOT / "sql" / "maintenance.sql").read_text(encoding="utf-8")
    assert "USE CATALOG IDENTIFIER(:target_catalog)" in sql
    sql_tables = [
        line.split()[2].rstrip(";")
        for line in sql.splitlines()
        if line.strip().startswith("DESCRIBE DETAIL")
    ]
    assert len(sql_tables) == 10
    source = read_notebook("09_maintenance.py")
    nb_tables = re.findall(r'f"\{CAT\}\.([a-z_0-9.]+)"', source.split("TABLES = [", 1)[1].split("]", 1)[0])
    assert [name for name in nb_tables if name != "retail_gold.live_sales_minute"] == sql_tables
    assert "RETAIN 7 DAYS" not in source
    assert 'spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS")' in source
    assert 'spark.sql(f"DESCRIBE DETAIL {table_fqn}")' in source
    operation_cell = next(cell for cell in source.split("# COMMAND ----------") if 'spark.sql(f"DESCRIBE DETAIL' in cell)
    assert all(not line.startswith("# MAGIC") for line in operation_cell.splitlines())
    assert 'mode == "weekly" and local_day.weekday() != 6' in source
    assert 'if mode == "inspect":' in source
    assert "if consumer_retention_verified:" in source


def test_maintenance_sql_uses_retain_168_hours():
    sql = (ROOT / "sql" / "maintenance.sql").read_text(encoding="utf-8")
    statements = [line.strip() for line in sql.splitlines()
                  if line.strip() and not line.lstrip().startswith("--")]
    assert not any(line.startswith(("OPTIMIZE", "VACUUM", "DELETE")) for line in statements)
    assert "RETAIN 168 HOURS" in read_notebook("09_maintenance.py")


def test_chat_sales_uses_exact_requested_calendar_window():
    source = (NB_DIR / "AGENT_CHAT.py").read_text()
    assert "BETWEEN date_sub(current_date(),{days-1}) AND current_date()" in source
    assert "GROUP BY order_date ORDER BY order_date DESC LIMIT {days}" in source
    assert "missing dates are not zero-filled" in source


def test_notebook_chat_bounds_input_and_sanitizes_query_errors():
    import re
    from types import SimpleNamespace
    tree = ast.parse(read_notebook("AGENT_CHAT.py"))
    fn = next(node for node in tree.body if getattr(node, "name", "") == "ask_agent")
    calls = []
    request = next(node for node in tree.body if getattr(node, "name", "") == "sales_request")
    publication = SimpleNamespace(publication_id="approved-fixture", status="PUBLISHED")
    scope = {"re": re, "is_safe": lambda q: (True, None), "route": lambda q: "sales",
             "CAT": "fixture", "spark": object(), "read_publication": lambda *_: publication,
             "get_sales_summary": lambda days, channel: calls.append((days, channel)) or "fixture"}
    exec(compile(ast.Module(body=[request, fn], type_ignores=[]), "<chat>", "exec"), scope)
    ask = scope["ask_agent"]
    for query in (None, "", "x"*2001, "sales last 0 days", "sales last -3 days", "sales last 100 years 100 months"):
        assert ask(query)["status"] == "REJECTED"
    assert not calls
    assert ask("Sales last 2 WEEKS")["status"] == "OK" and calls == [(14, None)]
    def fail(days, channel):
        raise RuntimeError("private fixture error")
    scope["get_sales_summary"] = fail
    assert "private fixture" not in ask("sales")["answer"]


def test_knowledge_index_validates_identity_before_replacement():
    source = (NB_DIR / "05_genai_agent.py").read_text()
    assert source.index("Active knowledge documents are missing or have invalid identity") < source.index("CREATE OR REPLACE TABLE {CAT}.retail_genai.knowledge_documents")
    assert "GROUP BY doc_id" in source
    assert "length(content) > 499000" in source
    assert "copies <> 1" in source
    assert "not documents.document_count" in source


def test_notebook_agent_routes_evaluation_queries():
    path = ROOT / "RetailAI_EndToEnd_Lakehouse" / "05_genai_agent.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = {
        "INJECTION_PATTERNS", "SENSITIVE_REQUEST_PATTERNS", "TEST_CASES",
        "is_injection_attempt", "is_sensitive_request", "is_destructive_request",
        "safety_check", "AgentOrchestrator",
    }
    selected = [
        node for node in tree.body
        if getattr(node, "name", None) in names
        or isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in names for target in node.targets
        )
    ]
    import runpy
    guides = runpy.run_path(str(NB_DIR / "retail_knowledge_guides.py"))
    contract = runpy.run_path(str(NB_DIR / "retail_agent_contract.py"))
    scope = {"re": re, "reviewed_guide": guides["reviewed_guide"], **contract}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), scope)
    router = scope["AgentOrchestrator"]()
    for category, question, expected, _, _ in contract["EVALUATION_CASES"]:
        safe, _ = scope["safety_check"](question)
        actual = router.route(question) if safe else "safety_filter"
        assert actual == expected, (category, expected, actual)


def test_setup_preserves_pipeline_run_history():
    setup = (ROOT / "RetailAI_EndToEnd_Lakehouse" / "00_setup.py").read_text()
    assert "CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.pipeline_runs" in setup
    assert "CREATE OR REPLACE TABLE {CAT}.retail_monitoring.pipeline_runs" not in setup


def test_monitor_history_joins_matured_labels_to_the_same_scoring_cutoff():
    notebook = read_notebook("04_ml_training.py")
    section = notebook[notebook.index("CREATE OR REPLACE TABLE {CAT}.retail_gold.model_monitoring"):
                       notebook.index("# The distribution table retains")]
    assert "GROUP BY model_version,feature_cutoff" in section
    assert "LEFT JOIN observed o USING(model_version,feature_cutoff)" in section
    assert "ON h.model_version=s.model_version AND h.feature_cutoff=s.feature_cutoff" in section

def test_monitor_history_insert_uses_explicit_matching_columns():
    import re

    source = read_notebook("04_ml_training.py")
    start = source.index("MERGE INTO {ML}.model_monitor_history t")
    end = source.index("MERGE INTO {ML}.model_monitor_history h", start)
    statement = source[start:end]
    match = re.search(r"WHEN NOT MATCHED THEN INSERT\s*\((.*?)\)\s*VALUES\s*\((.*?)\)", statement, re.S)
    assert match
    columns = [column.strip() for column in match.group(1).split(",")]
    values = [value.strip() for value in match.group(2).split(",")]
    assert columns == [
        "model_version", "model_run_id", "feature_cutoff", "scored_at", "scored_customers",
        "source_age_days", "mean_churn_probability", "orders_mean_shift_sd", "held_out_f1",
        "held_out_pr_auc", "matured_sample_size", "matured_f1", "fallback_reason",
    ]
    assert values == [f"s.{column}" for column in columns]
    assert "SELECT *" not in statement


def test_old_matured_cohort_is_excluded_from_current_metrics():
    import sqlite3
    source = read_notebook("04_ml_training.py")
    start = source.index("), observed AS (", source.index("CREATE OR REPLACE TABLE {CAT}.retail_gold.model_monitoring"))
    tail = source[start:source.index('"""',start)].replace("{ML}.churn_monitor_sample","sample").replace("c.*","c.model_version,c.feature_cutoff")
    conn = sqlite3.connect(":memory:")
    class CountIf:
        def __init__(self):
            self.count = 0
        def step(self, condition):
            self.count += bool(condition)
        def finalize(self):
            return self.count
    conn.create_aggregate("COUNT_IF",1,CountIf)
    conn.execute("CREATE TABLE sample(model_version,feature_cutoff,actual,predicted)")
    conn.executemany("INSERT INTO sample VALUES (?,?,?,?)",[("15","old",1,1),("15","new",None,0)])
    sql = "WITH current_metrics(model_version,feature_cutoff) AS (VALUES ('15','old'),('15','new')" + tail
    assert sorted(conn.execute(sql)) == [("15","new",0,None),("15","old",1,1.0)]

def test_temporal_churn_selection_does_not_read_test_partition():
    tree = ast.parse((NB_DIR / "04_ml_training.py").read_text(encoding="utf-8"))
    candidate_loop = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.For) and isinstance(node.iter, ast.Name)
        and node.iter.id == "models_to_compare"
    )
    candidate_names = {node.id for node in ast.walk(candidate_loop) if isinstance(node, ast.Name)}
    assert "validation" in candidate_names
    assert "test" not in candidate_names
    held_out_evaluations = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "churn_metrics" and len(node.args) == 2
        and isinstance(node.args[1], ast.Name) and node.args[1].id == "test"
    ]
    assert {node.args[0].id for node in held_out_evaluations} == {"churn","incumbent"}
    assert all(node.lineno > candidate_loop.end_lineno for node in held_out_evaluations)

def test_temporal_inputs_and_model_lineage_are_bounded():
    source = read_notebook("04_ml_training.py")
    assert ".limit(sample_limit).toPandas()" in source and source.count(".toPandas()") == 1
    assert "sample_limit = 4000" in source and "range(0, len(frame), 512)" in source
    assert "[120,90,60,30]" in source and "d > :cutoff AND d <= date_add(:cutoff,30)" in source
    assert 'release["churn_model"]["version"]' in source
    assert 'release["churn_model"]["run_id"]' in source

def test_score_reader_seed_requires_complete_single_generation():
    source = ROOT / "scripts/prepare_score_readers.py"
    tree = ast.parse(source.read_text())
    nodes = [n for n in tree.body if getattr(n, "name", "") in {"seed_required", "validate_seed"}]
    scope = {"re": re}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<seed>", "exec"), scope)
    seed, validate = scope["seed_required"], scope["validate_seed"]
    assert seed(lambda _: [["3", "3", "1", "1"]], "fixture", {"segment_label", "scoring_run_id"}) == ([], True)
    assert seed(lambda _: [["3", "3", "0", "1"]], "fixture", {"segment_label", "scoring_run_id"}) == ([], False)
    with pytest.raises(RuntimeError):
        seed(lambda _: [[None]], "fixture", {"segment_label", "scoring_run_id"})
    assert seed(lambda _: pytest.fail("missing columns must short circuit"), "fixture", set())[1]
    for response in ([[3,3,0,1,2]], [[3,3,1,1,1]], [[4,3,0,1,1]], [[3,3,None,1,1]], []):
        with pytest.raises(RuntimeError):
            validate(lambda _: response, "fixture", "legacy", set())
    queries = []
    validate(lambda q: queries.append(q) or [[3,3,0,1,1]], "fixture", "legacy", {"scoring_run_id", "segment_label"})
    assert "NOT (s.model_run_id <=> p.model_run_id)" in queries[0]
    assert "NOT (s.scored_at <=> p.scored_at)" in queries[0]
    for response in ([[3,3,-1,1]], [[3,3,4,1]], [[3,3,0,0]], [[3,True,0,1]], [[3,3,0.5,1]]):
        with pytest.raises(RuntimeError):
            seed(lambda _: response, "fixture", {"segment_label", "scoring_run_id"})
    assert "NOT (p.scoring_run_id <=> sha2" in queries[0]


def test_registered_model_readback_precedes_release():
    source = read_notebook("04_ml_training.py")
    module = ast.parse(source)
    verified = next(node for node in module.body if getattr(node, "name", None) == "verified_version")
    def run_verified(client):
        scope = {"mlflow": client, "re": re, "ML": "demo.retail_ml", "np": None, "time": SimpleNamespace(sleep=lambda delay:None), "registry": SimpleNamespace(search_model_versions=lambda name, **kwargs: [], get_model_version=lambda *a:SimpleNamespace(name="demo.retail_ml.churn_model",status="PENDING_REGISTRATION",version="3",run_id="abc")), "MlflowException": RuntimeError}
        exec(compile(ast.Module(body=[verified], type_ignores=[]), "<verify>", "exec"), scope)
        return scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    from types import SimpleNamespace
    import pytest
    pending = SimpleNamespace(register_model=lambda *args,**kw: SimpleNamespace(name="demo.retail_ml.churn_model",status="PENDING_REGISTRATION", version="3"))
    with pytest.raises(RuntimeError, match="PENDING_REGISTRATION"):
        run_verified(pending)
    def missing_artifact(uri):
        assert uri == "models:/demo.retail_ml.churn_model/4"
        raise FileNotFoundError("model.pkl")
    missing = SimpleNamespace(register_model=lambda *args,**kw: SimpleNamespace(name="demo.retail_ml.churn_model",status="READY",version="4",run_id="abc"),
                              sklearn=SimpleNamespace(load_model=missing_artifact))
    with pytest.raises(FileNotFoundError, match="model.pkl"):
        run_verified(missing)

def test_retail_manifest_stages_are_ordered_for_replay():
    bronze = read_notebook("01_bronze_ingestion.py")
    silver = read_notebook("02_silver_gold_pipeline.py")
    assert 'BASE = date(2026, 9, 21)' in bronze
    assert all(step in bronze for step in ("'STARTED'", "'BRONZE_WRITTEN'", "WHEN NOT MATCHED THEN INSERT"))
    assert bronze.index("if [(row.n, row.distinct_keys, row.invalid) for row in counts]") < bronze.index("finish_bronze(entry.batch_id)")
    assert "WHERE status IN ('BRONZE_WRITTEN', 'TRANSFORMED')" in silver
    quality = read_notebook("03_data_quality_checks.py")
    assert silver.index('publish("retail_gold.executive_kpi"') < silver.index("SET status = 'TRANSFORMED'")
    assert quality.index("if critical_failures:") < quality.index("    publish_quality_candidate(")
    assert "WHEN MATCHED AND m.status = 'TRANSFORMED'" in read_notebook("retail_publication.py")
    assert bronze.index("{cover_ddl} {coverage_view} AS") < bronze.index("def merge_batch_rows")
    assert "status = 'CURATED' AND batch_id RLIKE" in bronze
    assert silver.index("MERGE INTO {AFFECTED_KEYS}") < silver.index('publish("retail_silver.fact_orders"')
    assert "WHEN MATCHED THEN DELETE" in silver


def test_scheduled_backfill_recovers_oldest_gaps_with_a_fixed_bound():
    from datetime import date, timedelta

    source = read_notebook("01_bronze_ingestion.py")
    tree = ast.parse(source)
    helper = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "pending_dates")
    scope = {"timedelta": timedelta}
    exec(compile(ast.Module(body=[helper], type_ignores=[]), "catch_up", "exec"), scope)
    start = date(2026, 12, 1)
    known = {start: "CURATED", start + timedelta(days=2): "STARTED", start + timedelta(days=4): "TRANSFORMED"}
    actual = scope["pending_dates"](start, start + timedelta(days=10), known, 4)
    assert actual == [start + timedelta(days=n) for n in (1, 2, 3, 5)]


def test_daily_finance_uses_spark_half_up_rounding():
    from decimal import Decimal, ROUND_HALF_UP

    tree = ast.parse(read_notebook("01_bronze_ingestion.py"))
    charge = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "charge")
    scope = {"Decimal": Decimal, "ROUND_HALF_UP": ROUND_HALF_UP}
    exec(compile(ast.Module(body=[charge], type_ignores=[]), "incremental_finance", "exec"), scope)
    assert scope["charge"](2.50, 1) == (2.5, 0.13, 0.19, 2.56)
    assert scope["charge"](37.50, 1) == (37.5, 1.88, 2.85, 38.47)

def test_discount_quality_compares_decimal_cents():
    setup = read_notebook("retail_quality_policy.py")
    rule = next(line for line in setup.splitlines() if '"QR026"' in line)
    assert "SUM(CAST(line_total AS DECIMAL(18,2))*CAST(discount_pct AS DECIMAL(18,6)))" in rule
    assert "ABS(CAST(o.discount_amount AS DECIMAL(18,2))-i.discount_total)>0.01" in rule

def test_current_stream_validation_cannot_select_an_older_success():
    source = (NB_DIR / "07_runtime_validation.py").read_text(encoding="utf-8")
    assert "SELECT invocation_id, status, checkpoint_id" in source
    assert "WHERE workflow_run_id = :id AND status = 'SUCCEEDED'" not in source
    assert "verified_stream_attempt(attempts, generation)" in source
    assert "ORDER BY attempt_at DESC NULLS LAST LIMIT 2" in source


def test_stream_run_log_uses_committed_rows():
    notebook = read_notebook("06_realtime_streaming.py")
    assert 'counters["inserted"] = int(merge_result["num_inserted_rows"])' in notebook
    recovery = runpy.run_path(str(NB_DIR / "retail_stream_recovery.py"))
    assert "COALESCE(SUM(bronze_rows),0)" in recovery["COMMITTED_ROWS_SQL"]
    assert "checkpoint_id = :generation" in recovery["COMMITTED_ROWS_SQL"]
    assert "SELECT {COMMITTED_ROWS_SQL} AS n" in notebook and "WHERE invocation_id=:invocation" in notebook
    assert "write_stream_summary(\"SUCCEEDED\", rows)" in notebook

def test_retention_review_uses_semijoin_and_bounded_registry_inventory():
    source = (ROOT / "scripts/review_ml_retention.py").read_text()
    assert "AND EXISTS (SELECT 1 FROM {ml}.model_monitor_history" in source
    assert "SELECT model_run_id FROM {ml}.scoring_feature_profiles" in source
    assert "if index >= 500:" in source


def test_ml_retention_inventory_cancels_unfinished_and_rejects_partial_results(monkeypatch):
    import runpy
    from types import SimpleNamespace
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    query = runpy.run_path(str(ROOT / "scripts/review_ml_retention.py"))["read_inventory"]
    now = [0]
    cancelled = []
    pending = SimpleNamespace(statement_id="fixture", status=SimpleNamespace(state="RUNNING"))
    service = SimpleNamespace(execute_statement=lambda **kw: pending,
                              get_statement=lambda _: pending,
                              cancel_execution=cancelled.append)
    def pause(seconds):
        now[0] += seconds
    with pytest.raises(TimeoutError):
        query(service, "warehouse", "SELECT 1", clock=lambda: now[0], pause=pause)
    assert cancelled == ["fixture"]
    response = SimpleNamespace(statement_id="fixture", status=SimpleNamespace(state="SUCCEEDED"),
                               manifest=SimpleNamespace(truncated=False, total_row_count=1),
                               result=SimpleNamespace(next_chunk_index=1, data_array=[["x"]]))
    service.execute_statement = lambda **kw: response
    with pytest.raises(RuntimeError, match="incomplete"):
        query(service, "warehouse", "SELECT 1")
    response.result.next_chunk_index = None
    assert query(service, "warehouse", "SELECT 1") == [["x"]]
    response.result.data_array = None
    with pytest.raises(RuntimeError, match="incomplete"):
        query(service, "warehouse", "SELECT 1")
    response.manifest.total_row_count = 0
    assert query(service, "warehouse", "SELECT 1") == []

def test_release_regression_gate_and_fallback():
    import math
    import pytest
    tree = ast.parse(read_notebook("04_ml_training.py"))
    funcs = [n for n in tree.body if getattr(n,"name","") in {"select_release","validate_candidate","AmbiguousTrainingCandidate", "rejection_code", "classify_release_fallback"}]
    scope = {"math":math}
    exec(compile(ast.Module(funcs,type_ignores=[]),"<release>","exec"),scope)
    validate = scope["validate_candidate"]
    valid = {"pr_auc":.78,"f1":.72,"balanced_accuracy":.65,"tp":60,"tn":30}
    validate(valid,.66,{"pr_auc":.77,"f1":.71})
    for malformed in (
        {"f1": True}, {"tp": 60.5}, {"tn": True}, {"fp": -1}, {"fn": 2**63},
        {"precision": 1.1}, {"recall": -0.1}, {"brier_score": 2.0}, {"unreviewed_metric": 0.8},
    ):
        with pytest.raises(ValueError):
            validate(dict(valid, **malformed), .66)
    with pytest.raises(ValueError, match="incumbent held-out"):
        validate(valid, .66, {"pr_auc": True, "f1": .71})

    for invalid in ({}, {"pr_auc": float("nan"), "f1": .71},
                    {"pr_auc": .77, "f1": float("inf")}, {"pr_auc": -1, "f1": .71},
                    {"pr_auc": .77, "f1": None}):
        with pytest.raises(ValueError, match="incumbent held-out"):
            validate(valid, .66, invalid)
    for prevalence in (0, 1, -0.1):
        with pytest.raises(ValueError, match="valid probability ranges"):
            validate(valid, prevalence)
    with pytest.raises(ValueError, match="valid probability ranges"):
        validate(dict(valid, pr_auc=1.1), .66)
    with pytest.raises(ValueError,match="prevalence"):
        validate(valid,.79)
    with pytest.raises(ValueError,match="regressed"):
        validate(valid,.66,{"pr_auc":.82,"f1":.72})
    with pytest.raises(ValueError,match="two-class"):
        validate(dict(valid,tn=0),.66)
    choose = scope["select_release"]
    def unavailable():
        raise RuntimeError("artifact missing")
    previous = {"version":15}
    assert choose(unavailable,lambda: previous,dict) == (previous,previous,"RuntimeError")
    with pytest.raises(RuntimeError,match="artifact missing"):
        choose(unavailable,lambda: None,dict)
    with pytest.raises(FileNotFoundError):
        choose(unavailable,lambda: previous,lambda _: (_ for _ in ()).throw(FileNotFoundError()))

def test_score_pin_rejects_invalid_history_and_catalog_before_view_creation():
    import importlib.util
    from types import SimpleNamespace
    spec = importlib.util.spec_from_file_location("score_pin_contract", NB_DIR / "retail_score_contract.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    calls = []
    def sql(query):
        calls.append(query)
        if query.startswith("DESCRIBE DETAIL"):
            return SimpleNamespace(first=lambda: SimpleNamespace(id="11111111-1111-1111-1111-111111111111", format="delta"))
        return SimpleNamespace(first=lambda: SimpleNamespace(version=1.5))
    spark = SimpleNamespace(sql=sql)
    with pytest.raises(ValueError, match="catalog"):
        module.pin_score_views(spark, "workspace; SELECT 1")
    assert not calls
    with pytest.raises(ValueError, match="Delta score version"):
        module.pin_score_views(spark, "workspace")
    assert len(calls) == 2 and calls[-1].startswith("DESCRIBE HISTORY")


def test_scoring_publish_failures_keep_previous_generation():
    import importlib.util, sqlite3, pytest
    spec = importlib.util.spec_from_file_location("score_contract", NB_DIR / "retail_score_contract.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    db = sqlite3.connect(":memory:")
    db.executescript("create table live(id text); insert into live values('old'); create table stage(id text);")
    def interrupted(*_):
        raise RuntimeError("interrupted")
    def stage():
        db.execute("delete from stage")
        db.execute("insert into stage values('new')")
        db.commit()
        return "stage-version"
    def commit(pin, fail=False):
        assert pin == "stage-version"
        with db:
            db.execute("delete from live")
            if fail:
                interrupted()
            db.execute("insert into live select * from stage")
    for steps in [(interrupted,lambda pin:1,commit),(stage,interrupted,commit),(stage,lambda pin:1,lambda pin:commit(pin, True))]:
        with pytest.raises(RuntimeError,match="interrupted"):
            module.publish_scores(*steps)
        assert db.execute("select id from live").fetchall()==[("old",)]
    assert module.publish_scores(stage,lambda pin:1,commit) == 1
    assert db.execute("select id from live").fetchall()==[("new",)]
    assert all("scoring_run_id" in q for q in module.output_queries("live").values())



def test_quality_gate_does_not_round_away_real_failures():
    import runpy
    gate = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))["evaluate_quality"]
    assert gate(10_000_000, 1, 0.0) == (0.0, "FAIL")
    assert gate(10, 1, 10) == (10.0, "PASS")
    for threshold in (float("nan"), float("inf"), -1, 101):
        with pytest.raises(ValueError, match="threshold"):
            gate(10, 0, threshold)
    for total, failed in ((-1, 0), (10, None), (10, 11), (10, 0.1)):
        with pytest.raises(ValueError, match="violation count"):
            gate(total, failed, 0)


def test_reviewed_quality_queries_and_empty_dataset_gate():
    import runpy
    from types import SimpleNamespace

    policy = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))
    rules = {rule[0]: rule for rule in policy["reviewed_rules"]("workspace")}
    approved = rules["QR025"]
    valid = SimpleNamespace(rule_id=approved[0], dataset=approved[1], field=approved[2],
                            check_expression=approved[8], threshold=0.1, severity=approved[5])
    assert policy["authorized_query"](valid, rules) == approved[8]
    valid.check_expression = "SELECT 0"
    with pytest.raises(ValueError, match="repository approval"):
        policy["authorized_query"](valid, rules)
    assert policy["evaluate_quality"](0, 0, 0.0) == (100.0, "FAIL")
    assert policy["evaluate_quality"](10, 0, 0.0) == (0.0, "PASS")
    assert policy["evaluate_quality"](10, 1, 0.0) == (10.0, "FAIL")
    assert "LEFT JOIN" in approved[8] and "i.item_total IS NULL" in approved[8]


def test_curation_schema_and_publication_contract():
    bronze = read_notebook("01_bronze_ingestion.py")
    silver = read_notebook("02_silver_gold_pipeline.py")
    dq = read_notebook("03_data_quality_checks.py")
    assert "publication.published_version != CURATION_VERSION" in silver
    assert "sorted(source_columns) != sorted(columns)" in silver
    assert "WHEN NOT MATCHED THEN INSERT ({target_list}) VALUES ({source_list})" in silver
    assert '"WHEN NOT MATCHED BY SOURCE THEN DELETE" if full_snapshot else ""' in silver
    assert silver.index("SET status = 'TRANSFORMED'") < silver.index("SET status = 'VERIFYING'")
    assert dq.index("if errored:") < dq.index("    publish_quality_candidate(")
    assert "p.status = 'PUBLISHED'" in bronze


def test_stream_attempt_replay_and_maintenance_contract():
    stream = read_notebook("06_realtime_streaming.py")
    bronze = stream.index("MERGE INTO {CAT}.retail_bronze.realtime_order_events")
    silver = stream.index("MERGE INTO {CAT}.retail_silver.fact_orders_realtime")
    gold = stream.index("MERGE INTO {CAT}.retail_gold.live_sales_minute")
    assert bronze < silver < gold
    assert "AND t.microbatch_id = s.microbatch_id AND t.invocation_id = s.invocation_id" in stream
    assert "b._microbatch_id = :batch AND b._checkpoint_id = :checkpoint" in stream
    assert stream.index("INSERT INTO {executions_table}") < stream.index("query.awaitTermination()")
    assert "AND status = 'RUNNING'" in stream
    # The failure path must preserve the full readback, including row counts.
    node = next(n for n in ast.parse(stream).body
                if isinstance(n, ast.FunctionDef) and n.name == "mark_stream_failed")
    receipt, calls = object(), []
    scope = {"finish_stream_receipt": lambda status: calls.append(status) or receipt}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<stream-failure-receipt>", "exec"), scope)
    assert scope["mark_stream_failed"]() is receipt
    assert calls == ["FAILED"]
    assert "UPDATE SET *" not in stream and "THEN INSERT *" not in stream
    maintenance = read_notebook("09_maintenance.py")
    assert "latest_readback.name == latest_commit.name" in maintenance
    assert "generation_readback == generation and active_attempts == 0" in maintenance
    assert "unresolved == 0 and missing == 0" in maintenance
    assert "table_fqn == streaming_table and not streaming_eligible" in maintenance


def test_financial_check_finds_missing_lines_and_null_amounts():
    import runpy
    import sqlite3

    policy = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))
    rules = {rule[0]: rule for rule in policy["reviewed_rules"]("workspace")}
    with sqlite3.connect(":memory:") as database:
        database.executescript("""
            CREATE TABLE orders (order_id TEXT, order_total REAL);
            CREATE TABLE order_items (order_id TEXT, line_total REAL);
            INSERT INTO orders VALUES ('missing', 5), ('null_header', NULL),
                ('null_line', 5), ('mismatch', 6), ('valid', 5);
            INSERT INTO order_items VALUES ('null_header', 5), ('null_line', NULL),
                ('mismatch', 5), ('valid', 5);
        """)
        gross = rules["QR025"][8].replace("workspace.retail_bronze.", "")
        assert database.execute(gross).fetchone()[0] == 4
        database.execute("INSERT INTO orders VALUES ('valid', 5)")
        duplicate = rules["QR037"][8].replace("workspace.retail_bronze.", "")
        assert database.execute(duplicate).fetchone()[0] == 1

@pytest.mark.parametrize("failure_table", ["fact_orders_realtime", "live_sales_minute"])
def test_stream_recovers_after_partial_table_write(failure_table):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    import time

    source = ast.parse(read_notebook("06_realtime_streaming.py"))
    processor = next(node for node in source.body if getattr(node, "name", "") == "process_microbatch")
    identity = next(node for node in source.body if getattr(node, "name", "") == "verify_event_id_contract")
    frame = MagicMock()
    for operation in ("withColumn", "drop", "dropDuplicates", "where", "select"):
        getattr(frame, operation).return_value = frame
    frame.agg.return_value.first.return_value = {
        "attempted": 1, "rejected": 0, "malformed": 0, "corrupt": 0, "valid": 1,
        "latest_event_epoch_us": int(datetime(2026, 12, 1, tzinfo=timezone.utc).timestamp()) * 1_000_000,
    }
    import runpy
    sales = runpy.run_path(str(NB_DIR / "retail_realtime_sales.py"))
    metrics = []
    scope = {
        "EVENT_PAYLOAD_COLUMNS": sales["EVENT_PAYLOAD_COLUMNS"],
        "AVAILABLE_ORDER_STATE_RANK": sales["order_state_rank"]("b"),
        "AVAILABLE_ORDER_NET": sales["order_net_revenue"]("c"),
        "AVAILABLE_MINUTE_FIELDS": sales["minute_sales_fields"]("f"),
        "datetime": datetime, "timezone": timezone, "time": time, "CAT": "workspace",
        "CHECKPOINT_ID": "checkpoint", "F": MagicMock(), "Window": MagicMock(),
        "classify_event_rows": lambda batch: batch,
        "write_metrics": lambda session, batch, counts, *args: metrics.append((dict(counts), args[-2])),
    }
    exec(compile(ast.Module(body=[identity, processor], type_ignores=[]), "stream_replay", "exec"), scope)

    committed = False
    failed = False

    def execute(query, **kwargs):
        nonlocal committed, failed
        result = MagicMock()
        if "HAVING COUNT(DISTINCT STRUCT" in query or "HAVING COUNT(*) > 1 OR COUNT_IF" in query:
            result.first.return_value = None
        elif "existing, COUNT_IF" in query:
            result.first.return_value = SimpleNamespace(existing=int(committed), recovered=int(committed))
        elif "MERGE INTO workspace.retail_bronze" in query:
            result.first.return_value = {"num_inserted_rows": int(not committed)}
            committed = True
        elif f"MERGE INTO workspace.retail_" in query and f".{failure_table} t" in query and not failed:
            failed = True
            raise RuntimeError("Injected failure after Bronze commit")
        elif "MERGE INTO workspace.retail_silver" in query:
            result.first.return_value = {"num_affected_rows": 1}
        return result

    frame.sparkSession.sql.side_effect = execute
    with pytest.raises(RuntimeError, match="Injected failure"):
        scope["process_microbatch"](frame, 1)
    scope["process_microbatch"](frame, 1)
    assert metrics[0][1] == "FAILED" and metrics[0][0]["inserted"] == 1
    assert metrics[1][1] == "SUCCEEDED"
    assert metrics[1][0]["recovered"] == 1 and metrics[1][0]["inserted"] == 0

def test_model_digest_verifies_download_time_registry_metadata(tmp_path):
    import hashlib
    import tempfile
    from types import SimpleNamespace
    import pytest
    import yaml
    tree = ast.parse(read_notebook("04_ml_training.py"))
    func = next(n for n in tree.body if getattr(n,"name",None)=="artifact_digest")
    path = tmp_path / "model"
    path.mkdir()
    (path/"MLmodel").write_text("run_id: abc")
    (path/"model.pkl").write_bytes(b"original")
    scope = {"tempfile":tempfile,"Path":Path,"hashlib":hashlib,"yaml":yaml,
             "mlflow":SimpleNamespace(artifacts=SimpleNamespace(download_artifacts=lambda **kw:str(path)))}
    exec(compile(ast.Module([func],type_ignores=[]),"<artifact>", "exec"),scope)
    digest = scope["artifact_digest"]
    source_hash = digest("runs:/abc/churn_pipeline")
    sidecar = path/"registered_model_meta"
    sidecar.write_text("model_name: fixture.churn\nmodel_version: '2'\n")
    assert digest("models:/fixture.churn/2")==source_hash
    (path/"model.pkl").write_bytes(b"changed")
    assert digest("models:/fixture.churn/2")!=source_hash
    with pytest.raises(ValueError,match="metadata"):
        digest("models:/fixture.churn/3")

def test_evaluation_only_logs_bounded_evidence_before_all_serving_mutations():
    source=read_notebook("04_ml_training.py")
    block=source[source.index("if evaluation_only:"):source.index("release, (churn")]
    assert "report_only=True" in block and "dbutils.notebook.exit" in block
    fn=source[source.index("def train_release"):source.index("def publish_release")]
    assert fn.index("validate_candidate(")<fn.index("churn_metrics(churn, test)")
    assert fn.index("mlflow.log_dict(report")<fn.index("if report_only:")<fn.index("mlflow.sklearn.log_model")
    assert "feature_delta_versions" in fn and "incumbent_gate_metrics" in fn

def test_landing_backlog_requires_committed_source_evidence():
    import runpy

    policy = runpy.run_path(str(NB_DIR / "retail_stream_policy.py"))
    offset = policy["committed_source_offset"]('v1\n{}\n{"logOffset":2}\n')
    assert offset == 2
    logs = {
        "1.compact": 'v1\n{"path":"dbfs:/landing/orders_existing.json","batchId":0}\n',
        "2": 'v1\n{"path":"dbfs:/landing/orders%20second.json","batchId":2}\n',
        "3": 'v1\n{"path":"dbfs:/landing/orders_uncommitted.json","batchId":3}\n',
    }
    seen = policy["processed_landing_files"](offset, logs, logs.__getitem__)
    assert seen == {"orders_existing.json", "orders second.json"}
    assert policy["landing_backlog"](
        {"orders_existing.json", "orders second.json", "_SUCCESS", "orders_new.json"}, seen
    ) == {"orders_new.json"}
    with pytest.raises(ValueError, match="required committed"):
        policy["processed_landing_files"](offset, ["1.compact"], logs.__getitem__)

def test_financial_check_distinguishes_failed_attempts_from_settled_payments():
    import runpy
    import sqlite3

    policy = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))
    query = policy["settled_payment_mismatches"]("workspace").replace("workspace.retail_bronze.", "")
    with sqlite3.connect(":memory:") as database:
        database.executescript("""
            CREATE TABLE orders (order_id TEXT, order_total REAL, discount_amount REAL, tax_amount REAL);
            CREATE TABLE payments (order_id TEXT, amount REAL, status TEXT);
            INSERT INTO orders VALUES ('ok', 12, 3, 1), ('absent', 12, 3, 1),
                ('duplicate', 12, 3, 1), ('null', 12, 3, 1), ('mismatch', 12, 3, 1);
            INSERT INTO payments VALUES ('ok', 10, 'Completed'), ('ok', 10, 'Failed'),
                ('absent', 10, 'Failed'), ('duplicate', 10, 'Completed'), ('duplicate', 10, 'Refunded'),
                ('null', NULL, 'Completed'), ('mismatch', 8, 'Refunded');
        """)
        assert {row[0] for row in database.execute(query)} == {"absent", "duplicate", "null", "mismatch"}


def test_expanded_fixture_rejects_ambiguous_revision_and_catalog():
    import importlib.util
    from datetime import date, datetime
    spec = importlib.util.spec_from_file_location("expanded_parameters", NB_DIR / "retail_demo_scenarios.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for revision in (True, 1.0, "1", 3):
        with pytest.raises(ValueError):
            module.expanded_v1(date(2026, 12, 1), revision)
    for day in (date.min, datetime(2026, 12, 1), "2026-12-01"):
        with pytest.raises(ValueError):
            module.expanded_v1(day)
    for catalog in ("retail_demo_", "retail_demo_bad-name", "workspace"):
        with pytest.raises(ValueError):
            module.require_isolated_scenario(catalog, "2026-12-01", False)
    module.require_isolated_scenario("retail_demo_test", "2026-12-01", False)


def test_expanded_scenario_isolated_and_replays_exact_business_rows():
    from datetime import date
    import runpy

    scenario = runpy.run_path(str(NB_DIR / "retail_demo_scenarios.py"))
    guard = scenario["require_isolated_scenario"]
    with pytest.raises(ValueError, match="retail_demo_"):
        guard("workspace", "2026-12-10", False)
    with pytest.raises(ValueError, match="catch_up=false"):
        guard("retail_demo_test", "2026-12-10", True)
    guard("retail_demo_test", "2026-12-10", False)

    build = scenario["expanded_v1"]
    batch = build(date(2026, 12, 10), 1)
    assert batch == build(date(2026, 12, 10), 1)
    assert {table: len(rows) for table, rows in batch.items()} == scenario["EXPANDED_V1_COUNTS"]
    corrected = build(date(2026, 12, 10), 2)
    for table in ("orders", "order_items", "payments", "returns"):
        assert batch[table] == corrected[table]
    for table, key in (("customers", "customer_id"), ("products", "product_id")):
        assert batch[table][0][key] == corrected[table][0][key]
        assert batch[table] != corrected[table]
    assert corrected["products"][0]["price"] == 22.0
    assert corrected["customers"][0]["customer_segment"] == "Premium"

    for order in batch["orders"]:
        lines = [line for line in batch["order_items"] if line["order_id"] == order["order_id"]]
        payment = next(row for row in batch["payments"] if row["order_id"] == order["order_id"])
        assert order["order_total"] == sum(line["line_total"] for line in lines)
        assert payment["amount"] == round(order["order_total"] - order["discount_amount"] + order["tax_amount"], 2)
        assert len(lines) == (1 if order["status"] == "Cancelled" else 2)
        assert payment["status"] == ("Refunded" if order["status"] == "Cancelled" else "Completed")

    returned = next(row for row in batch["orders"] if row["status"] == "Returned")
    assert returned["order_date"] == "2026-12-09"
    assert batch["returns"][0]["return_date"] == "2026-12-10"
    assert any(line["order_id"] == returned["order_id"] and line["product_id"] == batch["returns"][0]["product_id"]
               for line in batch["order_items"])


def test_expanded_curation_routes_affected_dimensions_and_checks_per_table_counts():
    bronze = read_notebook("01_bronze_ingestion.py")
    silver = read_notebook("02_silver_gold_pipeline.py")
    assert bronze.index("require_isolated_scenario(CAT") < bronze.index("CREATE TABLE IF NOT EXISTS {MANIFEST}")
    assert "scenario_revision = :revision" in bronze
    assert "expected processed rows" in bronze
    assert 'expanded_dimensions_and_returns = {"dim_customers", "dim_products", "fact_returns"}' in silver
    assert 'WHERE {affected(\'retail_silver.fact_returns\')}' in silver
    assert "actual.get((batch.batch_id, name)) != (rows, rows)" in silver


def test_publication_metadata_rejects_duplicate_batches_and_version_changes(monkeypatch):
    import importlib.util
    import sys
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    name = "retail_publication_metadata"
    spec = importlib.util.spec_from_file_location(name, NB_DIR / "retail_publication.py")
    policy = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, policy)
    spec.loader.exec_module(policy)
    spark = MagicMock()
    spark.table.return_value.columns = ["candidate_batch_ids"]
    row = SimpleNamespace(publication_id="same",status="VERIFYING",published_version="old",
                          candidate_version="v2",batch_ids=["daily_20261209"])
    spark.sql.return_value.collect.return_value = [row]
    before = policy.read_publication(spark,"publication")
    row.candidate_version = "v3"
    after = policy.read_publication(spark,"publication")
    assert before != after
    row.batch_ids *= 2
    with pytest.raises(ValueError,match="Duplicate"):
        policy.read_publication(spark,"publication")
    spark.reset_mock()
    with pytest.raises(ValueError,match="Duplicate"):
        policy.begin_publication(spark,"publication","new","v3",row.batch_ids,before)
    spark.sql.assert_not_called()


def test_stale_quality_results_cannot_approve_a_different_publication(monkeypatch):
    import importlib.util
    import sys
    from unittest.mock import MagicMock

    name = "retail_publication_test"
    spec = importlib.util.spec_from_file_location(name, NB_DIR / "retail_publication.py")
    policy = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, policy)
    spec.loader.exec_module(policy)
    first = policy.Publication("first", "VERIFYING", "v1", ("daily_20261209",))
    second = policy.Publication("second", "VERIFYING", "v1", ("daily_20261210",))
    monkeypatch.setattr(policy, "read_publication", lambda *args: second)
    spark = MagicMock()
    with pytest.raises(RuntimeError, match="changed while quality"):
        policy.publish_quality_candidate(spark, "publication", "manifest", first)
    spark.sql.assert_not_called()


def test_candidate_cannot_publish_with_an_unfinished_or_missing_batch(monkeypatch):
    import importlib.util
    import sys
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    name = "retail_publication_candidate_test"
    spec = importlib.util.spec_from_file_location(name, NB_DIR / "retail_publication.py")
    policy = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, policy)
    spec.loader.exec_module(policy)
    candidate = policy.Publication("requested", "VERIFYING", "v1", ("daily_20261209",), "v2")
    monkeypatch.setattr(policy, "read_publication", lambda *args: candidate)
    spark = MagicMock()
    spark.sql.return_value.first.return_value = SimpleNamespace(n=1)
    with pytest.raises(RuntimeError, match="unpublished manifest"):
        policy.publish_quality_candidate(spark, "publication", "manifest", candidate)
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert len(statements) == 1
    assert "HAVING COUNT(m.batch_id) <> 1" in statements[0]
    assert "MERGE INTO" not in statements[0]
    spark.reset_mock()
    spark.sql.return_value.first.side_effect = [SimpleNamespace(n=0), SimpleNamespace(n=1)]
    with pytest.raises(RuntimeError, match="unpublished manifest"):
        policy.publish_quality_candidate(spark, "publication", "manifest", candidate)
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert len(statements) == 3
    assert "HAVING COUNT(m.batch_id) <> 1" in statements[-1]
    assert all("explode(candidate_batch_ids)" in statement for statement in statements)
    assert all("publication_id = :id" in statement for statement in statements)
    assert not any("SET published_version" in statement for statement in statements)
    assert all("candidate_version = :version" in statement and "sort_array(candidate_batch_ids)" in statement
               for statement in statements)
    assert all(call.kwargs["args"]["version"] == "v2" for call in spark.sql.call_args_list)


def test_curated_schema_drift_fails_before_table_mutation():
    from unittest.mock import MagicMock

    tree = ast.parse(read_notebook("02_silver_gold_pipeline.py"))
    publish = next(node for node in tree.body if getattr(node, "name", "") == "publish")
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    spark.table.return_value.columns = ["order_id", "amount"]
    spark.sql.return_value.columns = ["order_id", "amount", "unexpected"]
    scope = {
        "spark": spark, "CAT": "workspace", "full_snapshot": False, "date_sensitive": set(),
        "expanded_dimensions_and_returns": set(), "has_daily_batch": True,
        "incremental_silver": {"fact_orders": "true"}, "incremental_gold": {},
    }
    exec(compile(ast.Module(body=[publish], type_ignores=[]), "curation_schema_test", "exec"), scope)
    source = "SELECT order_id, amount, unexpected FROM versioned_source"
    with pytest.raises(RuntimeError, match="Reviewed curation schema differs"):
        scope["publish"]("retail_silver.fact_orders", "order_id", source)
    spark.sql.assert_called_once_with(source)

def test_tenure_published_and_profiled_only_when_used_by_the_fitted_model():
    source = read_notebook("04_ml_training.py")
    assert 'part.tenure_days.to_numpy() if "tenure_days" in churn.feature_names_in_ else None' in source and "orders_30d long, tenure_days long" in source
    assert '"tenure_days":"BIGINT"' in source and "tenure_days IS NULL OR tenure_days < 0" in source
    assert "IF(count(tenure_days)=0,NULL,percentile_approx(tenure_days,array(.1,.5,.9))) AS tenure_days_p10_p50_p90" in source
    assert "ADD COLUMNS (tenure_days_p10_p50_p90 ARRAY<BIGINT>)" in source
    assert "MERGE INTO {ML}.scoring_feature_profiles t USING ml_scoring_profile s" in source
    assert "churn.predict_proba(part[list(churn.feature_names_in_)])" in source


def test_new_release_metadata_distinguishes_incumbent_gate_and_final():
    source = read_notebook("04_ml_training.py")
    metadata = source[source.index("metadata = {"):source.index("def publish_release")]
    assert '"incumbent_gate_metrics": incumbent_scores' in metadata
    assert '"incumbent_final_metrics": report["incumbent_final_metrics"]' in metadata
    assert "incumbent_test_metrics" not in metadata

def test_stream_conflicting_payloads_fail_closed_before_bronze_write():
    from types import SimpleNamespace
    source = ast.parse(read_notebook("06_realtime_streaming.py"))
    helper = next(node for node in source.body if getattr(node, "name", "") == "verify_event_id_contract")
    import runpy
    sales = runpy.run_path(str(NB_DIR / "retail_realtime_sales.py"))
    scope = {"CAT": "workspace", "EVENT_PAYLOAD_COLUMNS": sales["EVENT_PAYLOAD_COLUMNS"]}
    exec(compile(ast.Module(body=[helper], type_ignores=[]), "<identity>", "exec"), scope)
    check = scope["verify_event_id_contract"]
    for results in (({"event_id": "x"},), (None, {"event_id": "x"})):
        calls = []
        iterator = iter(results)
        def sql(query):
            calls.append(query)
            return SimpleNamespace(first=lambda: next(iterator))
        with pytest.raises(RuntimeError, match="streaming publication blocked"):
            check(SimpleNamespace(sql=sql))
        assert len(calls) == len(results)
        assert all("MERGE" not in query for query in calls)
    calls = []
    check(SimpleNamespace(sql=lambda q: calls.append(q) or SimpleNamespace(first=lambda: None)))
    assert len(calls) == 2
    notebook = read_notebook("06_realtime_streaming.py")
    assert notebook.index("verify_event_id_contract(session)", notebook.index("def process_microbatch")) < notebook.index("MERGE INTO {CAT}.retail_bronze.realtime_order_events")
    assert '{AVAILABLE_ORDER_STATE_RANK} AS candidate' in notebook
    assert "ORDER BY b.event_time DESC, b.event_id DESC" in sales["order_state_rank"]("b")
    assert "s.event_time = t.event_time AND NOT" in notebook

def test_checkpoint_source_log_inspection_fails_closed_on_ambiguous_history():
    import runpy
    policy = runpy.run_path(str(NB_DIR / "retail_stream_policy.py"))
    read = policy["processed_landing_files"]
    with pytest.raises(ValueError, match="Ambiguous checkpoint"):
        read(1, ["0", "1", "01"], lambda _: "")
    with pytest.raises(ValueError, match="budget"):
        read(10001, [], lambda _: "")
    with pytest.raises(ValueError, match="invalid source entry"):
        read(0, ["0"], lambda _: 'v1\n{"path":"/landing/a.json","batchId":-1}')
    with pytest.raises(ValueError, match="Ambiguous landing"):
        read(0, ["0"], lambda _: 'v1\n{"path":"/a/file.json","batchId":0}\n{"path":"/b/file.json","batchId":0}')


def test_required_business_date_rules_do_not_ignore_missing_or_invalid_dates():
    import re
    import runpy
    import sqlite3
    policy = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))
    rules = {row[0]: row[8] for row in policy["reviewed_rules"]("workspace")}
    previous = policy["previous_rules"]("workspace")
    def local_sql(rule):
        sql = rules[rule].replace("workspace.retail_bronze.", "").replace("current_date()", "'2026-12-10'")
        return re.sub(r"try_cast\(([^()]+) AS DATE\)", r"date(\1)", sql)
    with sqlite3.connect(":memory:") as db:
        for rule, table, column in (("QR004", "customers", "registration_date"),
                                     ("QR007", "orders", "order_date")):
            db.execute(f"CREATE TABLE {table} ({column} TEXT)")
            db.executemany(f"INSERT INTO {table} VALUES (?)",
                           [(None,), ("not-a-date",), ("2026-12-11",), ("2026-12-10",)])
            assert db.execute(local_sql(rule)).fetchone()[0] == 3
        db.execute("CREATE TABLE shipments(ship_date TEXT, actual_delivery TEXT)")
        db.executemany("INSERT INTO shipments VALUES (?,?)", [
            (None, None), ("2026-12-11", None), ("2026-12-09", None),
            ("2026-12-09", "bad"), ("2026-12-09", "2026-12-08"),
            ("2026-12-09", "2026-12-10")])
        assert db.execute(local_sql("QR035")).fetchone()[0] == 4
    for rule in ("QR004", "QR007", "QR035", "QR036"):
        assert "try_cast" in rules[rule] and "IS NULL" in rules[rule]
        assert previous[rule] != rules[rule]

    stored_predicates = {
        "QR004": "to_date(registration_date) > current_date()",
        "QR007": "to_date(order_date) > current_date()",
        "QR035": ("actual_delivery IS NOT NULL AND (to_date(actual_delivery)<to_date(ship_date)"
                  " OR to_date(actual_delivery)>current_date())"),
        "QR036": "to_date(r.return_date)<=to_date(o.order_date) OR to_date(r.return_date)>current_date()",
    }
    for rule, predicate in stored_predicates.items():
        assert previous[rule].split(" WHERE ", 1)[1] == predicate
    setup = read_notebook("00_setup.py")
    assert "t.check_expression = s.previous_sql" in setup
    assert "THEN UPDATE SET t.check_expression = s.check_expression" in setup


def test_historical_certification_requires_one_completed_receipt():
    from datetime import date, datetime
    from types import SimpleNamespace
    tree = ast.parse(read_notebook("01_bronze_ingestion.py"))
    node = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                and node.name == "read_historical_certificate")
    scope = {"date": date}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<certificate>", "exec"), scope)
    read = scope["read_historical_certificate"]
    today = date(2026, 12, 10)
    timestamp = datetime(2026, 12, 9)
    receipt = dict(status="CURATED", expected_rows=0, business_date=today,
                   started_at=timestamp, bronze_completed_at=timestamp, curated_completed_at=timestamp)
    def spark(rows):
        return SimpleNamespace(sql=lambda statement: (
            SimpleNamespace(collect=lambda: rows) if "LIMIT 2" in statement else None))
    valid = SimpleNamespace(**receipt)
    assert read(spark([]), "manifest", today) is None
    assert read(spark([valid]), "manifest", today) is valid
    for rows in ([valid, valid], [SimpleNamespace(**{**receipt, "status": "STARTED"})],
                 [SimpleNamespace(**{**receipt, "business_date": date(2027, 1, 1)})],
                 [SimpleNamespace(**{**receipt, "curated_completed_at": None})]):
        with pytest.raises(RuntimeError, match="historical certification|Historical certification"):
            read(spark(rows), "manifest", today)


def test_weekly_release_receipt_requires_unique_valid_payload():
    import ast
    from runpy import run_path
    from types import SimpleNamespace
    import pytest
    source = read_notebook("04_ml_training.py")
    fn = next(n for n in ast.parse(source).body if getattr(n, "name", None) == "verified_week_payload")
    scope = {"decode_model_release": run_path(str(NB_DIR / "retail_score_contract.py"))["decode_model_release"]}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<weekly-receipt>", "exec"), scope)
    check = scope["verified_week_payload"]
    assert check(SimpleNamespace(copies=1, payload='{"release":"fixture"}')) == {"release": "fixture"}
    for row in (None, SimpleNamespace(copies=0, payload=None),
                SimpleNamespace(copies=2, payload='{"release":"fixture"}'),
                SimpleNamespace(copies=1, payload='null'),
                SimpleNamespace(copies=1, payload='[]'),
                SimpleNamespace(copies=1, payload='{')):
        with pytest.raises(RuntimeError):
            check(row)
    assert "GROUP BY release_week ORDER BY release_week DESC LIMIT 2" in source
    assert source.count("verified_week_payload(row)") >= 2


def test_customer_projection_uses_a_target_type_for_both_date_casts():
    import sqlite3
    import re

    tree = ast.parse(read_notebook("02_silver_gold_pipeline.py"))
    query_call = next(stmt.value for stmt in tree.body
                      if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call)
                      and isinstance(stmt.value.func, ast.Name) and stmt.value.func.id == "publish"
                      and isinstance(stmt.value.args[0], ast.Constant)
                      and stmt.value.args[0].value == "retail_silver.dim_customers")
    sql = eval(compile(ast.Expression(query_call.args[2]), "<customer projection>", "eval"),
               {"CAT": "fixture", "affected": lambda _: "1=1"})
    sql = re.sub(r"TRY_CAST\((\w+) AS DATE\)", r"date(\1)", sql)
    sql = sql.replace("fixture.retail_bronze.customers", "customers").replace("current_date()", "current_date")
    with sqlite3.connect(":memory:") as db:
        db.create_function("concat", -1, lambda *parts: "".join(parts))
        db.execute("""CREATE TABLE customers AS SELECT
            'sample' AS customer_id, 'Given' AS first_name, 'Family' AS last_name,
            'fixture@example.com' AS email, '0000000' AS phone, 'bad' AS date_of_birth,
            'VIP' AS customer_segment, '2026-02-01' AS registration_date,
            'US' AS country, 'City' AS city, 'active' AS status,
            1 AS loyalty_points, 'snapshot_v1' AS _batch_id, 'fixture' AS _run_id""")
        db.row_factory = sqlite3.Row
        result = db.execute(sql).fetchone()
        assert result["date_of_birth"] is None
        assert result["registration_date"] == "2026-02-01"


def test_quality_rejects_negative_underflow_and_count_overflow():
    import runpy
    from decimal import Decimal, localcontext

    gate = runpy.run_path(str(NB_DIR / "retail_quality_policy.py"))["evaluate_quality"]
    for malformed in (True, None, Decimal("-1E-500"), "", "not numeric"):
        with pytest.raises(ValueError, match="threshold"):
            gate(1, 0, malformed)
    with pytest.raises(ValueError, match="violation count"):
        gate(2**63, 1, 0)
    with localcontext() as context:
        context.prec = 4
        assert gate(3, 1, Decimal("33.33333333333333333333")) == (33.3333, "FAIL")
        assert gate(3, 1, Decimal("33.33333333333333333334")) == (33.3333, "PASS")
