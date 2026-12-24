"""Exercise reader publication fences and active-score model labels offline."""

import ast
import json
from pathlib import Path
import runpy
import sqlite3
from types import SimpleNamespace

import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"


def test_model_summary_labels_follow_pinned_fallback_scores():
    path = NOTEBOOKS / "AGENT_CHAT.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    definition = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                      and node.name == "get_release_model_labels")
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE verified_releases(release_week, payload)")
        db.execute("CREATE TABLE pinned_churn_predictions(model_version, model_run_id, segmentation_version)")
        db.execute("INSERT INTO pinned_churn_predictions VALUES ('1', 'approved-original-run', '1')")
        for week, version, run_id, algorithm in (
            ("2026-12-07", "1", "approved-original-run", "LogisticRegression"),
            ("2026-12-14", "2", "unavailable-new-run", "RandomForestClassifier"),
        ):
            payload = {"churn_model": {"version": version, "run_id": run_id},
                       "segmentation_model": {"version": version},
                       "churn_algorithm_name": algorithm, "segmentation_k": 3}
            db.execute("INSERT INTO verified_releases VALUES (?, ?)", (week, json.dumps(payload)))

        def sql(statement):
            statement = statement.replace("fixture.retail_ml.verified_releases", "verified_releases")
            statement = statement.replace("get_json_object", "json_extract")
            statement = statement.replace("GROUP BY ALL", "GROUP BY model_version, model_run_id, segmentation_version")
            return SimpleNamespace(collect=lambda: [SimpleNamespace(payload=row[0]) for row in db.execute(statement)])

        scope = {"spark": SimpleNamespace(sql=sql), "CAT": "fixture", "json": json,
                 **runpy.run_path(str(NOTEBOOKS / "retail_score_contract.py"))}
        exec(compile(ast.Module(body=[definition], type_ignores=[]), str(path), "exec"), scope)
        assert scope[definition.name]() == {"churn_algorithm": "LogisticRegression", "segmentation_k": 3}
        db.execute("INSERT INTO pinned_churn_predictions VALUES ('2', 'unavailable-new-run', '2')")
        assert scope[definition.name]() is None


@pytest.mark.parametrize("payload", [
    '{"churn_algorithm_name":"First","churn_algorithm_name":"Second","segmentation_k":3}',
    '{"churn_algorithm_name":"Confirmed","segmentation_k":3,"other":1e1000}',
    json.dumps({"churn_algorithm_name": "Confirmed", "segmentation_k": 3, "other": "x" * 2_000_001}),
], ids=["duplicate-key", "nonfinite", "oversized"])
def test_model_labels_reject_ambiguous_nonfinite_or_oversized_receipts(payload):
    path = NOTEBOOKS / "AGENT_CHAT.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    definition = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                      and node.name == "get_release_model_labels")
    def sql(statement):
        return SimpleNamespace(collect=lambda: [SimpleNamespace(payload=payload)])
    scope = {"spark": SimpleNamespace(sql=sql), "CAT": "fixture", "json": json,
             **runpy.run_path(str(NOTEBOOKS / "retail_score_contract.py"))}
    exec(compile(ast.Module(body=[definition], type_ignores=[]), str(path), "exec"), scope)
    assert scope[definition.name]() is None


def publication(identity="published-1", status="PUBLISHED"):
    return SimpleNamespace(publication_id=identity, status=status)


def reader_fixture(before, after, rows):
    helpers = runpy.run_path(str(NOTEBOOKS / "retail_publication.py"))
    read = helpers["published_frame"]
    markers = iter((before, after))
    read.__globals__["read_publication"] = lambda *_: next(markers)
    calls = []

    class Frame:
        schema = "known-schema"

        def limit(self, amount):
            calls.append(("limit", amount))
            return self

        def collect(self):
            calls.append(("collect",))
            return rows

    spark = SimpleNamespace(
        sql=lambda statement: (calls.append(("query", statement)) or Frame()),
        createDataFrame=lambda data, schema: (calls.append(("freeze", schema)) or list(data)),
    )
    return read, spark, calls


@pytest.mark.parametrize("marker", [None, publication(status="TRANSFORMING"), publication(status="VERIFYING")])
def test_dashboard_reads_refuse_unpublished_inputs(marker):
    read, spark, calls = reader_fixture(marker, marker, [])
    with pytest.raises(RuntimeError, match="publication"):
        read(spark, "fixture.retail_monitoring.curation_publication", "SELECT generated_fixture")
    assert not calls


@pytest.mark.parametrize("after", [None, publication("new-generation"), publication(status="VERIFYING")])
def test_dashboard_does_not_display_rows_from_overlapping_publications(after):
    read, spark, calls = reader_fixture(publication(), after, [{"value": 1}])
    with pytest.raises(RuntimeError, match="publication"):
        read(spark, "fixture.retail_monitoring.curation_publication", "SELECT generated_fixture")
    assert not any(call[0] == "freeze" for call in calls)


def test_dashboard_materializes_only_a_complete_bounded_result():
    marker = publication()
    read, spark, calls = reader_fixture(marker, marker, [{"value": 1}])
    assert read(spark, "fixture.retail_monitoring.curation_publication", "SELECT generated_fixture") == [{"value": 1}]
    assert ("limit", 1001) in calls and calls[-1] == ("freeze", "known-schema")
    read, spark, calls = reader_fixture(marker, marker, [{}] * 1001)
    with pytest.raises(RuntimeError, match="budget"):
        read(spark, "fixture.retail_monitoring.curation_publication", "SELECT generated_fixture")
    assert not any(call[0] == "freeze" for call in calls)
