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

    def test_foreign_workspace_is_rejected_before_upload(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid", "DATABRICKS_TOKEN": "test"}):
            with self.assertRaisesRegex(ValueError, "authorized workspace"):
                publisher.files_request("PUT", "/Volumes/example/project/staging/a.parquet", Path("not-opened"))
