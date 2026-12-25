"""Additional curation publication evidence contracts, offline."""
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/retail_publication.py"
spec = importlib.util.spec_from_file_location("curation_integrity_batch2", SOURCE)
policy = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = policy
spec.loader.exec_module(policy)


def spark_for(**overrides):
    spark = MagicMock()
    values = dict(publication_id="candidate", status="VERIFYING",
                  published_version="previous", candidate_version="next",
                  batch_ids=["daily_20261209"])
    values.update(overrides)
    spark.table.return_value.columns = ["candidate_batch_ids"]
    spark.sql.return_value.collect.return_value = [SimpleNamespace(**values)]
    return spark


def test_requires_explicit_batch_collection():
    for batches in ("daily_20261209", {"daily_20261209": True}, None):
        with pytest.raises(ValueError, match="collection"):
            policy.validated_batch_ids(batches)
    assert policy.validated_batch_ids([]) == ()


def test_calendar_dates_not_just_eight_digits():
    for batch in ("daily_20260230", "expanded_v1_20261301", "daily_00000101"):
        with pytest.raises(ValueError, match="calendar date"):
            policy.validated_batch_ids([batch])
    assert policy.validated_batch_ids(["daily_20240229"]) == ("daily_20240229",)


def test_malformed_prior_published_version_fails_closed():
    for value in (" ", False, 123):
        with pytest.raises(RuntimeError, match="metadata"):
            policy.read_publication(spark_for(published_version=value), "publication")
    assert policy.read_publication(spark_for(published_version=None), "publication").published_version is None


def test_nonstring_status_is_rejected():
    for status in ([], {}, 1, None):
        with pytest.raises(RuntimeError, match="metadata"):
            policy.read_publication(spark_for(status=status), "publication")


def test_unsafe_table_names_never_reach_spark():
    spark = MagicMock()
    for table in ("bad; DROP TABLE x", "workspace..table", "a.b.c.d", "bad name"):
        with pytest.raises(ValueError, match="identifier"):
            policy.read_publication(spark, table)
        with pytest.raises(ValueError, match="identifier"):
            policy.begin_publication(spark, table, "new", "v2", [], None)
        with pytest.raises(ValueError, match="identifier"):
            policy.publish_quality_candidate(spark, "publication", table, None)
    spark.table.assert_not_called()
    spark.sql.assert_not_called()


def test_direct_quality_commit_requires_verifying_state(monkeypatch):
    candidate = policy.Publication("candidate", "TRANSFORMING", "old", (), "new")
    monkeypatch.setattr(policy, "read_publication", lambda *args: candidate)
    spark = MagicMock()
    with pytest.raises(RuntimeError, match="VERIFYING"):
        policy.publish_quality_candidate(spark, "publication", "manifest", candidate)
    spark.sql.assert_not_called()


def test_malformed_remaining_count_cannot_activate_publication(monkeypatch):
    candidate = policy.Publication("candidate", "VERIFYING", "old", (), "new")
    monkeypatch.setattr(policy, "read_publication", lambda *args: candidate)
    for count in (None, False, -1, 0.0, "0"):
        spark = MagicMock()
        spark.sql.return_value.first.side_effect = [SimpleNamespace(n=0), SimpleNamespace(n=count)]
        with pytest.raises(RuntimeError, match="Invalid remaining"):
            policy.publish_quality_candidate(spark, "publication", "manifest", candidate)
        assert not any("SET published_version" in call.args[0] for call in spark.sql.call_args_list)


@pytest.mark.parametrize("changed", ["status", "published_version", "candidate_version", "batch_ids"])
def test_begin_curation_does_not_overwrite_a_changed_predecessor(monkeypatch, changed):
    import sqlite3

    previous = policy.Publication("existing", "VERIFYING", "v1", ("daily_20261209",), "v2")
    observed = {
        "publication_id": "existing", "status": "VERIFYING", "published_version": "v1",
        "candidate_version": "v2", "batch_ids": "daily_20261209",
    }
    observed[changed] = {"status": "PUBLISHED", "published_version": "v4",
                         "candidate_version": "v4", "batch_ids": "daily_20261208"}[changed]
    spark = MagicMock()
    spark.table.return_value.columns = ["candidate_batch_ids"]

    def execute_merge(statement, *, args):
        # Apply the actual MERGE predicate to one predecessor row in a local
        # relational fixture. Sort-array is the only Spark-specific expression.
        predicate = statement.split("WHEN MATCHED AND ", 1)[1].split(" THEN UPDATE SET", 1)[0]
        predicate = predicate.replace("t.", "").replace("sort_array(candidate_batch_ids)", "batch_ids")
        predicate = predicate.replace("CAST(array('daily_20261209') AS ARRAY<STRING>)", "'daily_20261209'")
        predicate = predicate.replace("<=>", "IS")
        with sqlite3.connect(":memory:") as db:
            actual, = db.execute(f"""
                SELECT CASE WHEN {predicate} THEN 1 ELSE 0 END FROM (
                    SELECT :existing_id publication_id, :existing_status status,
                           :existing_prior published_version, :existing_version candidate_version,
                           :existing_batches batch_ids
                )""", {**args, "existing_id": observed["publication_id"],
                        "existing_status": observed["status"], "existing_prior": observed["published_version"],
                        "existing_version": observed["candidate_version"], "existing_batches": observed["batch_ids"]}).fetchone()
        if actual:
            observed.update(publication_id="new", status="TRANSFORMING",
                            candidate_version="v3", batch_ids="daily_20261210")

    spark.sql.side_effect = execute_merge
    monkeypatch.setattr(policy, "read_publication", lambda *_: policy.Publication(
        observed["publication_id"], observed["status"], observed["published_version"],
        (observed["batch_ids"],), observed["candidate_version"]))
    with pytest.raises(RuntimeError, match="changed before transformation"):
        policy.begin_publication(spark, "publication", "new", "v3", ["daily_20261210"], previous)
    assert observed["publication_id"] == "existing"


def test_begin_curation_cannot_adopt_same_id_after_failed_fence(monkeypatch):
    original = policy.Publication("collision", "TRANSFORMING", "v1", (), "v2")
    monkeypatch.setattr(policy, "read_publication", lambda *_: original)
    spark = MagicMock()
    with pytest.raises(ValueError, match="generation"):
        policy.begin_publication(spark, "publication", original.publication_id, "v2", (), original)
    spark.sql.assert_not_called()


def test_candidate_and_reader_reject_excessive_batches_instead_of_constructing_a_wider_query():
    from datetime import date, timedelta
    excessive = [f"daily_{date(2020, 1, 1) + timedelta(days=offset):%Y%m%d}" for offset in range(1001)]
    with pytest.raises(ValueError, match="batch budget"):
        policy.validated_batch_ids(excessive)


@pytest.mark.parametrize("field", ["publication_id", "published_version", "candidate_version"])
def test_publication_rejects_ambiguous_whitespace_envelopes(field):
    with pytest.raises(RuntimeError, match="metadata"):
        policy.read_publication(spark_for(**{field: "  valid  "}), "publication")
