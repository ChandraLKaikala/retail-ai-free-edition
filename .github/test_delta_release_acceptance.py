"""Exercise clean install, migration, and recovery on real local Delta tables."""

from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import SchemaMismatchError
from deltalake.schema import Field, PrimitiveType
import pyarrow as pa


def rows(records):
    return pa.Table.from_pylist(records)


class DeltaReleaseAcceptance(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.target = Path(scratch.name) / "delta"
        self.legacy = [
            {"id": 100, "value": 5},
            {"id": 200, "value": 9},
        ]

    def test_clean_install_and_repeated_initialization_preserve_current_data(self):
        write_deltalake(self.target, rows(self.legacy), mode="ignore")
        installed = DeltaTable(self.target)
        self.assertEqual(installed.version(), 0)
        self.assertCountEqual(installed.to_pyarrow_table(engine="datafusion").to_pylist(), self.legacy)

        write_deltalake(self.target, rows([{"id": 300, "value": 20}]), mode="ignore")
        reopened = DeltaTable(self.target)
        self.assertEqual(reopened.version(), 0)
        self.assertCountEqual(reopened.to_pyarrow_table(engine="datafusion").to_pylist(), self.legacy)

    def test_additive_column_preserves_old_readers_and_delta_restore(self):
        write_deltalake(self.target, rows(self.legacy))
        upgraded = DeltaTable(self.target)
        previous_version = upgraded.version()
        upgraded.alter.add_columns(Field("quality", PrimitiveType("string"), nullable=True))
        write_deltalake(
            self.target,
            rows([{"id": 300, "value": 20, "quality": "verified"}]),
            mode="append",
        )
        current = DeltaTable(self.target)
        self.assertEqual(current.version(), previous_version + 2)
        self.assertCountEqual(current.to_pyarrow_table(engine="datafusion", columns=["id", "value"]).to_pylist(),
                              self.legacy + [{"id": 300, "value": 20}])
        projected = current.to_pyarrow_table(engine="datafusion").to_pylist()
        self.assertCountEqual(projected, [{**record, "quality": None} for record in self.legacy]
                              + [{"id": 300, "value": 20, "quality": "verified"}])

        current.restore(previous_version)
        restored = DeltaTable(self.target)
        self.assertGreater(restored.version(), previous_version + 2)
        self.assertEqual(restored.to_pyarrow_table(engine="datafusion").column_names, ["id", "value"])
        self.assertCountEqual(restored.to_pyarrow_table(engine="datafusion").to_pylist(), self.legacy)

    def test_incompatible_writer_fails_without_changing_the_last_good_version(self):
        write_deltalake(self.target, rows(self.legacy))
        with self.assertRaisesRegex(SchemaMismatchError, "Cannot cast field value"):
            write_deltalake(self.target, rows([{"id": 300, "value": [1, 2]}]), mode="append")
        current = DeltaTable(self.target)
        self.assertEqual(current.version(), 0)
        self.assertCountEqual(current.to_pyarrow_table(engine="datafusion").to_pylist(), self.legacy)

    def test_profile_merge_retries_keep_first_measurement_for_each_generation(self):
        notebook = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
        sql = notebook.read_text().split("MERGE INTO {ML}.scoring_feature_profiles t USING ml_scoring_profile s")[1]
        predicate = re.fullmatch(r"\s*ON (.+?)\s+WHEN NOT MATCHED THEN INSERT \*", sql.split('"""')[0])
        self.assertIsNotNone(predicate)
        original = {"scoring_run_id": "old", "value": 1}
        first = {"scoring_run_id": "new", "value": 2}
        write_deltalake(self.target, rows([original]))
        for row in (first, first, dict(first, value=3)):
            (DeltaTable(self.target).merge(rows([row]), predicate.group(1), source_alias="s", target_alias="t")
             .when_not_matched_insert_all().execute())
        actual = DeltaTable(self.target).to_pyarrow_table(engine="datafusion").to_pylist()
        self.assertCountEqual(actual, [original, first])

    def test_interrupted_publication_leaves_old_pointer_and_retry_is_idempotent(self):
        pointer = self.target.parent / "active"
        baseline = [{"version": "old", **record} for record in self.legacy]
        candidate = [
            {"version": "new", "id": 100, "value": 7},
            {"version": "new", "id": 200, "value": 13},
        ]
        write_deltalake(self.target, rows(baseline))
        write_deltalake(pointer, rows([{"version": "old"}]))

        def active_rows():
            entry = DeltaTable(pointer).to_pyarrow_table(engine="datafusion").to_pylist()[0]["version"]
            return DeltaTable(self.target).to_pyarrow_table(engine="datafusion", filters=[("version", "=", entry)]).to_pylist()

        write_deltalake(self.target, rows(candidate[:1]), mode="append")
        candidate_rows = DeltaTable(self.target).to_pyarrow_table(engine="datafusion", filters=[("version", "=", "new")]).to_pylist()
        self.assertEqual(len(candidate_rows), 1)
        self.assertCountEqual(active_rows(), baseline)

        for _ in range(2):
            write_deltalake(self.target, rows(candidate), mode="overwrite", predicate="version = 'new'")
            staged = DeltaTable(self.target).to_pyarrow_table(engine="datafusion", filters=[("version", "=", "new")]).to_pylist()
            self.assertCountEqual(staged, candidate)
        self.assertCountEqual(active_rows(), baseline)
        write_deltalake(pointer, rows([{"version": "new"}]), mode="overwrite")
        self.assertCountEqual(active_rows(), candidate)


if __name__ == "__main__":
    unittest.main()
