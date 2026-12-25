"""Regression tests for replay-safe public history writes."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from public_data import publish_history as publisher


class HistoryPublicationTest(unittest.TestCase):
    def test_merge_uses_stable_key_and_changes_only(self):
        columns = ("source_key", "price", "reference_date")
        with patch.object(publisher, "history", SimpleNamespace(METADATA_COLUMNS=("reference_date",))):
            sql = publisher.merge_sql("isolated.observations", "source_rows", columns, "source_key")
        self.assertIn("ON dst.source_key = src.source_key", sql)
        self.assertIn("WHEN MATCHED AND (NOT (dst.price <=> src.price))", sql)
        self.assertNotIn("dst.reference_date <=>", sql)
        self.assertIn("WHEN NOT MATCHED THEN INSERT", sql)
        self.assertNotIn("NOT MATCHED BY SOURCE", sql)

    def test_incomplete_parquet_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "batch.parquet"
            file.write_bytes(b"PAR1 payload")
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                publisher.file_digest(file)

    def test_mismatched_revision_is_rejected_before_network(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(publisher.refresh, "statement") as sql:
            file = Path(directory) / "batch.parquet"
            with self.assertRaises(ValueError):
                publisher.publish(file, "invalid", "missing", 1)
            sql.assert_not_called()

    def test_existing_keys_are_checked_before_the_merge(self):
        marker = publisher.MARKER
        for matches, can_merge in (([["2", "1"]], False), ([["1", "1"]], True)):
            with self.subTest(matches=matches), tempfile.TemporaryDirectory() as directory:
                responses = [
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["1", "1", "0"]], matches, [], [["1", "1", "0"]],
                ]
                batch = Path(directory) / "batch.parquet"
                batch.write_bytes(b"PAR1fixturePAR1")
                digest = publisher.file_digest(batch)
                with (
                    patch.object(publisher.refresh, "statement", side_effect=responses) as sql,
                    patch.object(publisher, "files_request") as files,
                    patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
                ):
                    if can_merge:
                        publisher.publish(batch, "a" * 40, digest, 1)
                    else:
                        with self.assertRaisesRegex(ValueError, "duplicate existing history keys"):
                            publisher.publish(batch, "a" * 40, digest, 1)
                queries = [call.args[0] for call in sql.call_args_list]
                self.assertIn("LEFT JOIN", queries[6])
                self.assertTrue(queries[6].startswith("SELECT count(*)"))
                self.assertEqual(sum("MERGE INTO" in query for query in queries), int(can_merge))
                self.assertEqual(
                    [call.args[0] for call in files.call_args_list],
                    ["PUT", "DELETE"] if can_merge else ["PUT"],
                )

    def test_magic_only_is_not_a_parquet_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            for data in (b"PAR1", b"PAR1PAR1"):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    publisher.file_digest(path)

    def test_invalid_attempt_and_metadata_stop_before_workspace_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement") as sql,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "invalid", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "run attempt"):
                    publisher.publish(path, "a" * 40, digest, 1)
                with patch.object(publisher.history, "METADATA_COLUMNS", ("missing",), create=True):
                    with self.assertRaisesRegex(ValueError, "metadata contract"):
                        publisher.publish(path, "a" * 40, digest, 1)
                sql.assert_not_called()

    def test_external_delta_cannot_be_adopted_using_only_a_marker(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "EXTERNAL"]],
                ]),
                patch.object(publisher, "files_request") as files,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "Unrecognized public history table"):
                    publisher.publish(path, "a" * 40, digest, 1)
                files.assert_not_called()

    def test_manifest_rejects_duplicate_unknown_and_oversized_fields(self):
        revision = "a" * 40
        digest = "b" * 64
        manifest = {"revision": revision, "digest": digest, "upstream_revision": "e" * 40, "rows": 3}
        valid = json.dumps(manifest)
        invalid = (
            valid.replace('"digest"', '"revision": "wrong", "digest"'),
            valid.replace('"digest"', '"unknown": 1, "digest"'),
            json.dumps({**manifest, "rows": True}),
            json.dumps({**manifest, "upstream_revision": "unknown"}),
            valid + " " * 513,
        )
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": revision,
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher, "publish") as publish,
        ):
            receipt = Path(directory) / "public-history.json"
            for contents in invalid:
                receipt.write_text(contents)
                os.environ["FETCH_HISTORY_SHA256"] = publisher.refresh.digest(contents)
                with self.assertRaises(ValueError):
                    publisher.main("publish")
            publish.assert_not_called()
            receipt.write_text(valid)
            os.environ["FETCH_HISTORY_SHA256"] = publisher.refresh.digest(valid)
            publisher.main("publish")
            publish.assert_called_once_with(receipt.with_suffix(".parquet"), revision, digest, 3)

    def test_runner_requires_validated_local_count_and_upstream_revision(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": "a" * 40,
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher.history, "build", return_value={"rows": 0, "source_revision": "b" * 40}) as build,
            patch.object(publisher, "file_digest", return_value="c" * 64),
        ):
            receipt = Path(directory) / "public-history.json"
            for details in ({"rows": 0, "source_revision": "b" * 40},
                            {"rows": True, "source_revision": "b" * 40},
                            {"rows": 3, "source_revision": None}):
                build.return_value = details
                with self.assertRaisesRegex(ValueError, "history diagnostics"):
                    publisher.main("fetch")
                self.assertFalse(receipt.exists())

    def test_bad_workflow_revision_rejects_fetch_before_upstream_requests(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": "unversioned",
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher.history, "build") as build,
        ):
            with self.assertRaisesRegex(ValueError, "revision or branch"):
                publisher.main("fetch")
            build.assert_not_called()

    def test_foreign_workspace_is_rejected_before_upload(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid", "DATABRICKS_TOKEN": "test"}):
            with self.assertRaisesRegex(ValueError, "authorized workspace"):
                publisher.files_request("PUT", "/Volumes/example/project/staging/a.parquet", Path("not-opened"))

    def test_only_canonical_positive_workflow_attempts_reach_sql(self):
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "batch.parquet"
            batch.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(batch)
            for run_id, attempt in (("0", "1"), ("042", "1"), ("42", "0"), ("42", "01")):
                with (
                    self.subTest(run_id=run_id, attempt=attempt),
                    patch.dict(os.environ, {"GITHUB_RUN_ID": run_id, "GITHUB_RUN_ATTEMPT": attempt}),
                    patch.object(publisher.refresh, "statement", return_value=[]) as sql,
                ):
                    with self.assertRaisesRegex(ValueError, "run attempt"):
                        publisher.publish(batch, "a" * 40, digest, 1)
                    sql.assert_not_called()

    def test_changed_file_cannot_reach_the_upload_request(self):
        workspace = publisher.refresh.WORKSPACE
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "batch.parquet"
            batch.write_bytes(b"PAR1oldpayloadPAR1")
            digest = publisher.file_digest(batch)
            batch.write_bytes(b"PAR1newpayloadPAR1")
            with (
                patch.dict(os.environ, {"DATABRICKS_HOST": workspace, "DATABRICKS_TOKEN": "fixture"}),
                patch.object(publisher, "build_opener") as opener,
            ):
                with self.assertRaisesRegex(ValueError, "digest"):
                    publisher.files_request("PUT", "/Volumes/workspace/project/staging/a.parquet",
                                            batch, expected_digest=digest)
                opener.return_value.open.assert_not_called()

    def test_history_cannot_publish_unvalidated_observation_fields(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "batch.parquet"
            batch.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(batch)
            with (
                patch.object(publisher, "files_request"),
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["1", "1", "1"]], [["1", "1"]], [], [["1", "1", "0"]],
                ]) as sql,
            ):
                with self.assertRaisesRegex(ValueError, "invalid history observation"):
                    publisher.publish(batch, "a" * 40, digest, 1)
                statement = sql.call_args_list[5].args[0]
                self.assertIn("observation_id <= 0", statement)
                self.assertIn("observation_date >", statement)
                self.assertFalse(any("MERGE INTO" in call.args[0] for call in sql.call_args_list))

    def test_history_preflight_rejects_noncanonical_or_incomplete_sql_counts(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "batch.parquet"
            batch.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(batch)
            for summary in ([["01", "01", "0"]], [["1", "1"]], [["1", "1", None]], [["2", "2", "0"]]):
                with (
                    self.subTest(summary=summary),
                    patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
                    patch.object(publisher, "files_request"),
                    patch.object(publisher.refresh, "statement", side_effect=[
                        [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                        summary, [["01", "01"]], [], [["01", "01", "0"]],
                    ]) as sql,
                ):
                    with self.assertRaisesRegex(ValueError, "invalid history observations"):
                        publisher.publish(batch, "a" * 40, digest, 1)
                    self.assertFalse(any("MERGE INTO" in call.args[0] for call in sql.call_args_list))
