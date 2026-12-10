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
EXPECTED_JOB_TASKS = ["00_setup", "01", "02", "03", "04", "05", "06", "07", "09"]

# The 10 E2E task keys, in run order.
EXPECTED_JOB_TASK_KEYS = [
    "setup",
    "bronze_ingestion",
    "silver_gold_pipeline",
    "data_quality_checks",
    "ml_training",
    "genai_agent",
    "realtime_streaming",
    "refresh_realtime_lakeflow",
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
    # All 9 E2E notebook tasks must be covered (no silent omission).
    assert len(notebook_paths) == 9, (
        "resources/job.yml: expected 9 notebook_task paths (the E2E job); "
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

def test_quality_rules_use_null_safe_not_exists():
    source = read_notebook("00_setup.py")
    found = set(re.findall(r'"(QR\d{3})"', source))
    expected = {f"QR{i:03d}" for i in range(1, 37)}
    assert found == expected, (
        f"00_setup.py must define exactly QR001-QR036; missing: "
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
        "00_setup.py still contains null-unsafe 'NOT IN (SELECT ...)' — "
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


def test_e2e_job_has_nine_sequential_tasks_ending_in_maintenance():
    """The E2E job is 10 tasks, strictly sequential, maintenance last.

    Maintenance (OPTIMIZE + VACUUM) runs as the final task of
    retail_ai_e2e_job, not as a manual weekly step: it must depend on
    runtime_validation, point at the 09_maintenance notebook, and the job
    must stay paused with max_concurrent_runs 1 (Free Edition).
    """
    job_doc = load_yaml(ROOT / "resources" / "job.yml")
    jobs = job_doc.get("resources", {}).get("jobs", {})
    job = jobs["retail_ai_e2e_job"]
    tasks = job.get("tasks", [])
    assert len(tasks) == 10, (
        "retail_ai_e2e_job must have 10 tasks (9 processing tasks + "
        f"maintenance); found {len(tasks)}"
    )
    assert [t.get("task_key") for t in tasks] == EXPECTED_JOB_TASK_KEYS, (
        "retail_ai_e2e_job tasks must run in order: "
        f"{EXPECTED_JOB_TASK_KEYS}"
    )
    # Strictly sequential: every task after the first depends on exactly
    # the previous task, and on nothing else.
    for previous, task in zip(tasks, tasks[1:]):
        assert task.get("depends_on") == [{"task_key": previous["task_key"]}], (
            f"task {task.get('task_key')!r} must depend only on "
            f"{previous['task_key']!r} (sequential chain); found "
            f"{task.get('depends_on')!r}"
        )
    assert not tasks[0].get("depends_on"), "first task must have no depends_on"
    refresh = next(t for t in tasks if t["task_key"] == "refresh_realtime_lakeflow")
    assert refresh["pipeline_task"] == {
        "pipeline_id": "${resources.pipelines.retail_ai_realtime_pipeline.id}",
        "full_refresh": False,
    }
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


def test_maintenance_notebook_matches_maintenance_sql():
    """09_maintenance.py must cover exactly the 11 tables in maintenance.sql.

    The notebook is the job's maintenance implementation; the .sql file is
    the standalone/manual equivalent. If the two lists drift, one of them
    silently skips a table, so the test parses both and compares them.
    """
    sql = (ROOT / "sql" / "maintenance.sql").read_text(encoding="utf-8")
    sql_tables = [
        line.split()[1].rstrip(";").split(".", 1)[1]
        for line in sql.splitlines()
        if line.strip().startswith("OPTIMIZE")
    ]
    assert len(sql_tables) == 11, (
        f"sql/maintenance.sql must OPTIMIZE 11 tables; found {len(sql_tables)}"
    )
    source = read_notebook("09_maintenance.py")
    nb_tables = re.findall(r'f"\{CAT\}\.([a-z_0-9.]+)"', source)
    assert nb_tables == sql_tables, (
        "09_maintenance.py TABLES must match sql/maintenance.sql OPTIMIZE "
        f"list exactly; notebook: {nb_tables}, sql: {sql_tables}"
    )
    # Every VACUUM in the notebook uses RETAIN 168 HOURS (3 sites: the
    # Cell 1 and Cell 2 markdown plus the spark.sql call); RETAIN 7 DAYS
    # is a Databricks parse error and must not appear anywhere.
    assert "RETAIN 7 DAYS" not in source, (
        "09_maintenance.py must not contain 'RETAIN 7 DAYS' (Databricks "
        "VACUUM only accepts RETAIN <n> HOURS)"
    )
    assert source.count("RETAIN 168 HOURS") == 3, (
        "09_maintenance.py must mention RETAIN 168 HOURS exactly 3 times "
        f"(2 markdown cells + 1 VACUUM call); found "
        f"{source.count('RETAIN 168 HOURS')}"
    )
    # No RETAIN 7 DAYS in executable SQL either (comment-only lines
    # excluded, so prose cannot hide a bad statement).
    executable = [
        line for line in sql.splitlines()
        if line.strip() and not line.strip().startswith("--")
    ]
    assert not any("RETAIN 7 DAYS" in line for line in executable), (
        "sql/maintenance.sql has a RETAIN 7 DAYS in executable SQL"
    )
    assert sum(
        1 for line in executable if line.strip().startswith("VACUUM")
    ) == 11, "sql/maintenance.sql must have 11 executable VACUUM statements"


def test_maintenance_sql_uses_retain_168_hours():
    """Databricks VACUUM only accepts RETAIN <n> HOURS, not DAYS.

    Live failure 2026-12-09 (JohnSnow maintenance Cell 4):
    [PARSE_SYNTAX_ERROR] Syntax error at or near 'DAYS' for
    VACUUM ... RETAIN 7 DAYS. 168 HOURS is exactly 7 days.
    """
    sql = (ROOT / "sql" / "maintenance.sql").read_text(encoding="utf-8")
    assert "RETAIN 7 DAYS" not in sql
    assert sql.count("RETAIN 168 HOURS") == 13  # 11 statements + 2 header comments
    assert sum(1 for line in sql.splitlines() if line.strip().startswith("VACUUM") and "RETAIN 168 HOURS" in line) == 11
    assert sum(1 for line in sql.splitlines() if line.strip().startswith("VACUUM")) == 11
    assert sum(1 for line in sql.splitlines() if line.strip().startswith("OPTIMIZE")) == 11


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
    scope = {"re": re}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), scope)
    router = scope["AgentOrchestrator"]()
    assert len(scope["TEST_CASES"]) == 55
    for category, question, expected in scope["TEST_CASES"]:
        safe, _ = scope["safety_check"](question)
        actual = router.route(question) if safe else "safety_filter"
        assert actual == expected, (category, expected, actual)


def test_setup_preserves_pipeline_run_history():
    setup = (ROOT / "RetailAI_EndToEnd_Lakehouse" / "00_setup.py").read_text()
    assert "CREATE TABLE IF NOT EXISTS {CAT}.retail_monitoring.pipeline_runs" in setup
    assert "CREATE OR REPLACE TABLE {CAT}.retail_monitoring.pipeline_runs" not in setup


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
    assert len(held_out_evaluations) == 1
    assert held_out_evaluations[0].lineno > candidate_loop.end_lineno

def test_temporal_inputs_and_model_lineage_are_bounded():
    source = read_notebook("04_ml_training.py")
    assert ".limit(sample_limit).toPandas()" in source and source.count(".toPandas()") == 1
    assert "sample_limit = 4000" in source and "range(0, len(frame), 512)" in source
    assert "(90, 60, 30)" in source and "d > :cutoff AND d <= date_add(:cutoff,30)" in source
    assert 'release["churn_model"]["version"]' in source
    assert 'release["churn_model"]["run_id"]' in source

def test_registered_model_readback_precedes_release():
    source = read_notebook("04_ml_training.py")
    module = ast.parse(source)
    verified = next(node for node in module.body if getattr(node, "name", None) == "verified_version")
    def run_verified(client):
        scope = {"mlflow": client, "ML": "demo.retail_ml", "np": None, "registry": SimpleNamespace(search_model_versions=lambda name: []), "MlflowException": RuntimeError}
        exec(compile(ast.Module(body=[verified], type_ignores=[]), "<verify>", "exec"), scope)
        return scope["verified_version"]("churn_model", "runs:/abc/churn_pipeline", [1])
    from types import SimpleNamespace
    import pytest
    pending = SimpleNamespace(register_model=lambda *args: SimpleNamespace(status="PENDING_REGISTRATION", version="3"))
    with pytest.raises(RuntimeError, match="PENDING_REGISTRATION"):
        run_verified(pending)
    def missing_artifact(uri):
        assert uri == "models:/demo.retail_ml.churn_model/4"
        raise FileNotFoundError("model.pkl")
    missing = SimpleNamespace(register_model=lambda *args: SimpleNamespace(status="READY", version="4"),
                              sklearn=SimpleNamespace(load_model=missing_artifact))
    with pytest.raises(FileNotFoundError, match="model.pkl"):
        run_verified(missing)
