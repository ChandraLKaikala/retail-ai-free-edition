"""Regression tests for replay-safe public history writes."""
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
                publisher.publish(file, "invalid", "missing")
            sql.assert_not_called()

    def test_existing_keys_are_checked_before_the_merge(self):
        marker = publisher.MARKER
        for matches, can_merge in (([["2", "1"]], False), ([["1", "1"]], True)):
            with self.subTest(matches=matches), tempfile.TemporaryDirectory() as directory:
                responses = [
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA"]],
                    [["1", "1", "5"]], matches, [], [["1", "1", "0"]],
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
                        publisher.publish(batch, "a" * 40, digest)
                    else:
                        with self.assertRaisesRegex(ValueError, "duplicate existing history keys"):
                            publisher.publish(batch, "a" * 40, digest)
                queries = [call.args[0] for call in sql.call_args_list]
                self.assertIn("LEFT JOIN", queries[6])
                self.assertTrue(queries[6].startswith("SELECT count(*)"))
                self.assertEqual(sum("MERGE INTO" in query for query in queries), int(can_merge))
                self.assertEqual(
                    [call.args[0] for call in files.call_args_list],
                    ["PUT", "DELETE"] if can_merge else ["PUT"],
                )

    def test_foreign_workspace_is_rejected_before_upload(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid", "DATABRICKS_TOKEN": "test"}):
            with self.assertRaisesRegex(ValueError, "authorized workspace"):
                publisher.files_request("PUT", "/Volumes/example/project/staging/a.parquet", Path("not-opened"))
