"""Regression checks for Open Prices historical export privacy and integrity."""

from datetime import date
from decimal import Decimal
from email.message import Message
import hashlib
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from public_data import history


class OpenPricesDownloadTests(unittest.TestCase):
    def test_pinned_download_must_match_published_size_and_digest(self):
        contents = b"parquet fixture"
        revision = "a" * 40
        checksum = hashlib.sha256(contents).hexdigest()
        with TemporaryDirectory() as directory:
            path = Path(directory) / "download"
            with patch.object(history, "_export_revision", return_value=(revision, len(contents), checksum)):
                with patch.object(history, "_open", return_value=BytesIO(contents)) as request:
                    self.assertEqual(history._download_export(path), revision)
                self.assertEqual(path.read_bytes(), contents)
                self.assertEqual(request.call_args.args[0], f"{history.SOURCE_URL}/resolve/{revision}/prices.parquet")

            for advertised_size, advertised_hash in ((len(contents) - 1, checksum), (len(contents), "0" * 64)):
                path.unlink()
                with self.subTest(advertised_size=advertised_size, advertised_hash=advertised_hash):
                    with patch.object(history, "_export_revision", return_value=(revision, advertised_size, advertised_hash)):
                        with patch.object(history, "_open", return_value=BytesIO(contents)):
                            with self.assertRaisesRegex(ValueError, "published"):
                                history._download_export(path)

    def test_malformed_export_metadata_is_rejected_at_the_boundary(self):
        details = {"sha": "a" * 40, "cardData": {"license": "odbl"}}
        for responses in (([],), ({**details, "cardData": None},), (details, None),
                          (details, [None]), (details, [{"path": "prices.parquet", "size": 10, "lfs": []}])):
            with self.subTest(responses=responses), patch.object(history, "_metadata", side_effect=responses):
                with self.assertRaisesRegex(ValueError, "metadata|license"):
                    history._export_revision()

    def test_metadata_cannot_overwrite_a_duplicate_provenance_value(self):
        response = BytesIO(b'{"sha":"first","sha":"second"}')
        response.headers = Message()
        response.status = 200
        with patch.object(history, "_open", return_value=response):
            with self.assertRaisesRegex(ValueError, "Duplicate public JSON field"):
                history._metadata(history.SOURCE_URL)

    def test_https_host_and_port_are_checked_for_redirects(self):
        redirect = history._DatasetRedirect(history._FILE_HOSTS)
        for url in ("http://huggingface.co/file", "https://huggingface.co.evil.invalid/file",
                    "https://secret@huggingface.co/file", "https://huggingface.co:8443/file"):
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, "Unexpected"):
                redirect.redirect_request(None, None, 302, "", {}, url)
        history._check_url("https://us.aws.cdn.hf.co/signed-download", history._FILE_HOSTS)


@unittest.skipUnless(find_spec("duckdb"), "DuckDB is required for the historical adapter")
class OpenPricesProjectionTests(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "result.parquet"
        self.connection = duckdb.connect(config={"threads": 2})
        self.addCleanup(self.connection.close)
        self.connection.execute("""
            CREATE TABLE fixture (
                id BIGINT, type VARCHAR, product_code VARCHAR, category_tag VARCHAR,
                price DECIMAL(10,3), price_without_discount DECIMAL(10,3),
                price_per VARCHAR, currency VARCHAR, price_is_discounted BOOLEAN,
                location_osm_address_country_code VARCHAR, date DATE, duplicate_of BIGINT,
                owner VARCHAR, owner_comment VARCHAR, proof_file_path VARCHAR,
                location_osm_id BIGINT, location_osm_lat DOUBLE, product_name VARCHAR
            );
            INSERT INTO fixture VALUES
                (3, 'CATEGORY', NULL, 'en:café', 3.25, NULL, 'KILOGRAM', 'EUR', false,
                 'fr', DATE '2025-12-18', NULL, 'owner', 'comment', 'proof', 1, 25.5, 'product name'),
                (2, 'PRODUCT', '9988', NULL, 15, NULL, NULL, 'USD', false,
                 'US', DATE '2026-12-18', 1, 'owner', 'comment', 'proof', 1, 25.5, 'product name'),
                (1, 'PRODUCT', '0000123456789', NULL, 0, 2.099, NULL, 'USD', true,
                 NULL, DATE '2009-04-09', NULL, 'owner', 'comment', 'proof', 1, 25.5, 'product name'),
                (4, 'CATEGORY', NULL, 'en:someone@example.invalid', NULL, NULL, NULL, NULL, NULL,
                 NULL, NULL, NULL, 'owner', 'comment', 'proof', 1, 25.5, 'product name');
        """)

    def _fixture_download(self, path):
        self.connection.sql("SELECT * FROM fixture").write_parquet(str(path))
        return "b" * 40

    def test_historical_projection_excludes_sensitive_fields_and_preserves_optional_values(self):
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            diagnostics = history.build(self.path)

        self.assertEqual(diagnostics, {
            "source_revision": "b" * 40,
            "source_rows": 4,
            "source_marked_duplicates": 1,
            "rows": 3,
            "min_date": "2009-04-09",
            "max_date": "2025-12-18",
            "currencies": 2,
            "countries": 1,
            "missing_dates": 1,
            "missing_currencies": 1,
            "missing_item_labels": 1,
            "missing_countries": 2,
        })
        projected = self.connection.read_parquet(str(self.path))
        self.assertEqual(tuple(projected.columns), history.COLUMNS)
        self.assertEqual(projected.fetchall(), [
            (1, date(2009, 4, 9), None, "USD", "PRODUCT", Decimal("0"), Decimal("2.099"),
             "0000123456789", "0000123456789", "PRODUCT", True),
            (3, date(2025, 12, 18), "FR", "EUR", "KILOGRAM", Decimal("3.25"), None,
             None, "en:café", "CATEGORY", False),
            (4, None, None, None, None, None, None, None, None, "CATEGORY", None),
        ])
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_future_observation_cannot_replace_verified_history(self):
        self.connection.execute("UPDATE fixture SET date = DATE '2999-01-01' WHERE id = 1")
        self.path.write_bytes(b"prior artifact")
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            with self.assertRaisesRegex(ValueError, "future observation dates"):
                history.build(self.path)
        self.assertEqual(self.path.read_bytes(), b"prior artifact")

    def test_repeated_canonical_id_keeps_previous_artifact_untouched(self):
        self.connection.execute("INSERT INTO fixture SELECT * FROM fixture WHERE id = 1")
        self.path.write_bytes(b"prior artifact")
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            with self.assertRaisesRegex(ValueError, "invalid observation identifiers"):
                history.build(self.path)
        self.assertEqual(self.path.read_bytes(), b"prior artifact")
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_invalid_keys_cannot_be_hidden_by_duplicate_filter(self):
        self.path.write_bytes(b"verified")
        for key, marker in ((None, 1), (0, 1), (-1, 1), (3, 1), (2, 2), (2, -1), (2, 0)):
            self.connection.execute("UPDATE fixture SET id = ?, duplicate_of = ? WHERE duplicate_of IS NOT NULL",
                                    [key, marker])
            with self.subTest(key=key, marker=marker), patch.object(
                    history, "_download_export", side_effect=self._fixture_download):
                with self.assertRaisesRegex(ValueError, "invalid observation identifiers"):
                    history.build(self.path)
                self.assertEqual(self.path.read_bytes(), b"verified")

    def test_historical_negative_reference_price_keeps_verified_artifact(self):
        self.connection.execute("UPDATE fixture SET price_without_discount = -0.01 WHERE id = 1")
        self.path.write_bytes(b"verified")
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            with self.assertRaisesRegex(ValueError, "invalid observation identifiers, counts, or amounts"):
                history.build(self.path)
        self.assertEqual(self.path.read_bytes(), b"verified")

    def test_negative_amount_below_projected_scale_is_rejected_before_rounding(self):
        self.connection.execute("ALTER TABLE fixture ALTER price SET DATA TYPE DECIMAL(18,10)")
        self.connection.execute("UPDATE fixture SET price = -0.000000001 WHERE id = 1")
        self.path.write_bytes(b"verified")
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            with self.assertRaisesRegex(ValueError, "invalid observation identifiers, counts, or amounts"):
                history.build(self.path)
        self.assertEqual(self.path.read_bytes(), b"verified")

    def test_lossy_export_conversions_cannot_replace_a_verified_artifact(self):
        self.path.write_bytes(b"prior")
        for expression in (
            "id + 0.25 AS id", "CAST(date AS TIMESTAMP) AS date",
            "CAST(2 AS INTEGER) AS price_is_discounted", "CAST(product_code AS BIGINT) AS product_code",
            "price + 0.000000001 AS price",
            "price_without_discount + 0.000000001 AS price_without_discount",
            "CAST(duplicate_of AS VARCHAR) AS duplicate_of",
        ):
            def download(path):
                self.connection.sql(f"SELECT * REPLACE ({expression}) FROM fixture").write_parquet(str(path))
                return "d" * 40

            with self.subTest(expression=expression), patch.object(history, "_download_export", side_effect=download):
                with self.assertRaises(ValueError):
                    history.build(self.path)
                self.assertEqual(self.path.read_bytes(), b"prior")

    def test_bulk_export_does_not_expand_non_ascii_country_into_an_ascii_code(self):
        self.connection.execute("UPDATE fixture SET location_osm_address_country_code = 'uſ' WHERE id = 1")
        with patch.object(history, "_download_export", side_effect=self._fixture_download):
            history.build(self.path)
        self.assertEqual(self.connection.read_parquet(str(self.path)).select("country_code").fetchall(),
                         [(None,), ("FR",), (None,)])


if __name__ == "__main__":
    unittest.main()
