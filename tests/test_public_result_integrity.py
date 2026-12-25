"""Exercise publisher result boundaries with the warehouse's inline JSON shape."""
import os
import unittest
from unittest.mock import patch

from public_data import refresh


class PublicResultIntegrity(unittest.TestCase):
    def read(self, manifest, rows, **extra):
        reply = {"statement_id": "12345678-1234-1234-1234-123456789abc",
                 "status": {"state": "SUCCEEDED"}, "manifest": manifest,
                 "result": {**({"data_array": rows} if rows else {}), **extra}}
        with patch.dict(os.environ, {"DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture"}), \
                patch.object(refresh, "request_json", return_value=reply):
            return refresh.statement("SELECT 1")

    def test_inline_chunk_evidence_must_match_the_actual_rows(self):
        chunk = {"chunk_index": 0, "row_offset": 0, "row_count": 1}
        manifest = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                    "format": "JSON_ARRAY", "chunks": [chunk]}
        self.assertEqual(self.read(manifest, [["1"]]), [["1"]])
        self.assertEqual(self.read({"total_row_count": 0, "total_chunk_count": 0,
                                    "truncated": False}, []), [])
        for chunks in ([], None, [None], [chunk, chunk], [{}], [dict(chunk, row_count=True)],
                       [dict(chunk, chunk_index=1)], [dict(chunk, row_offset=1)], [dict(chunk, row_count=2)]):
            with self.subTest(chunks=chunks), self.assertRaises(RuntimeError):
                self.read(dict(manifest, chunks=chunks), [["1"]])

    def test_inline_schema_must_match_projection_order_and_width(self):
        base = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False}
        columns = [{"position": 0}, {"position": 1}]
        rows = [["1", None]]
        self.assertEqual(self.read(dict(base, schema={"column_count": 2, "columns": columns}), rows), rows)
        for fields in ([], [None, None], columns[::-1], columns[:1], columns * 2,
                       [{"position": False}, {"position": 1}], [{"position": 0}] * 2):
            with self.subTest(fields=fields), self.assertRaises(RuntimeError):
                self.read(dict(base, schema={"column_count": 2, "columns": fields}), rows)
        for change, data in (({"format": "ARROW_STREAM"}, rows), ({}, [[]]),
                             ({"total_row_count": 21}, rows * 21)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.read({**base, **change}, data)

    def test_optional_sizes_agree_across_manifest_chunk_and_inline_result(self):
        chunk = {"chunk_index": 0, "row_offset": 0, "row_count": 1}
        base = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False}
        rows = [["1"]]
        for total, part, result in ((5, 5, 5), (5, None, None), (None, 5, None),
                                    (None, None, 5), (None, 5, 5), (5, None, 5)):
            manifest = dict(base, chunks=[dict(chunk, byte_count=part) if part is not None else chunk])
            if total is not None:
                manifest["total_byte_count"] = total
            extra = {"byte_count": result} if result is not None else {}
            self.assertEqual(self.read(manifest, rows, **extra), rows)
        for total, part, result in ((6, 5, 5), (5, 6, 5), (5, 5, 6)):
            with self.subTest(total=total, part=part, result=result), self.assertRaises(RuntimeError):
                self.read(dict(base, total_byte_count=total, chunks=[dict(chunk, byte_count=part)]),
                          rows, byte_count=result)
        self.assertEqual(self.read({"total_row_count": 0, "total_chunk_count": 0,
                                    "total_byte_count": 0, "chunks": []}, [], byte_count=0), [])

    def test_invalid_sizes_cannot_stand_alone(self):
        chunk = {"chunk_index": 0, "row_offset": 0, "row_count": 1}
        for size in (True, 5.0, "5", -1, None, 2**63):
            for manifest, result in (({"total_byte_count": size}, {}),
                                     ({"chunks": [dict(chunk, byte_count=size)]}, {}),
                                     ({}, {"byte_count": size})):
                with self.subTest(manifest=manifest, result=result), self.assertRaises(RuntimeError):
                    self.read(manifest, [["1"]], **result)

    def test_empty_link_list_is_inline_and_does_not_disable_continuation_checks(self):
        for rows in ([], [["1"]]):
            manifest = {"total_row_count": len(rows), "total_chunk_count": len(rows), "truncated": False}
            for links in (None, []):
                self.assertEqual(self.read(manifest, rows, external_links=links), rows)
            for links in ([{}], ["link"], {}, False, ""):
                with self.subTest(links=links), self.assertRaises(RuntimeError):
                    self.read(manifest, rows, external_links=links)
            for continuation in ({"next_chunk_index": 1}, {"next_chunk_internal_link": "/next"}):
                with self.subTest(continuation=continuation), self.assertRaises(RuntimeError):
                    self.read(manifest, rows, external_links=[], **continuation)
