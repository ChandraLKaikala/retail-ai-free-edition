"""Regression checks for the public Open Prices snapshot adapter."""

from datetime import date
from decimal import Decimal
import unittest

from public_data import source


TODAY = date(2026, 12, 20)


def product(**overrides):
    return {
        "id": 1,
        "type": "PRODUCT",
        "product_code": "0012345678905",
        "date": "2026-12-18",
        "currency": "USD",
        "price": 6.19,
        "price_per": None,
        "price_is_discounted": False,
        "location": {"osm_address_country_code": "us", "address": "example street"},
        "product": {"product_name": "contributor text"},
        "proof": {"url": "https://example.invalid/private-path"},
        "owner": "contributor name",
        "owner_comment": "contributor comment",
        "receipt_quantity": 4,
        **overrides,
    }


def page(items):
    return {"items": items, "page": 1, "pages": 1, "total": len(items), "size": source.PAGE_SIZE}


class PublicPricesTests(unittest.TestCase):
    def test_first_page_is_complete_before_filtering(self):
        sample = page([product()])
        for key in ("page", "pages", "total", "size"):
            for invalid in (None, False, True, 0, -1, 1.0, "1", 2):
                with self.subTest(key=key, invalid=invalid), self.assertRaisesRegex(ValueError, "pagination"):
                    source.feed(lambda url: {**sample, key: invalid}, TODAY)
            with self.subTest(missing=key), self.assertRaisesRegex(ValueError, "pagination"):
                source.feed(lambda url: {k: v for k, v in sample.items() if k != key}, TODAY)
        full = page([product(id=i + 1) for i in range(100)])
        self.assertEqual(len(source.feed(lambda url: dict(full, total=101, pages=2), TODAY)), 100)
        with self.assertRaisesRegex(ValueError, "pagination"):
            source.feed(lambda url: dict(sample, total=101, pages=2), TODAY)

    def test_invalid_duplicate_reference_must_not_hide_observations(self):
        for marker in (True, False, 0, -1, 2**63, 1, "2", {}, []):
            with self.subTest(marker=marker), self.assertRaisesRegex(ValueError, "duplicate reference"):
                source.feed(lambda url: page([product(duplicate_of=marker), product(id=2)]), TODAY)

    def test_filtered_prices_still_require_unique_valid_ids(self):
        for exclusion in ({"date": "2025-01-01"}, {"duplicate_of": 7}):
            for identity in (1, None, False, -1, 0, 2**63, "1"):
                records = [product(), product(id=identity, **exclusion)]
                for rows in (records, records[::-1]):
                    with self.subTest(exclusion=exclusion, identity=identity), self.assertRaisesRegex(
                            ValueError, "observation ID"):
                        source.feed(lambda url: page(rows), TODAY)

    def test_projects_only_allowed_fields_and_preserves_currency_and_unit(self):
        calls = []

        def fetch(url):
            calls.append(url)
            return page([
                product(),
                product(id=2, type="CATEGORY", product_code=None,
                        category_tag="en:tomatoes", currency="EUR", price=Decimal("2.800"),
                        price_per="KILOGRAM", price_is_discounted=True,
                        location={"osm_address_country_code": "FR"}),
                product(id=3, currency="SEK", price=24, location=None, price_is_discounted=None),
            ])

        packaged, weight, unknown_country = source.feed(fetch, TODAY)
        self.assertEqual(calls, ["https://prices.openfoodfacts.org/api/v1/prices?size=100&order_by=-created"])
        self.assertEqual(packaged, {
            "observation_id": 1,
            "observation_date": "2026-12-18",
            "country_code": "US",
            "currency": "USD",
            "price_unit": "PRODUCT",
            "price": "6.19",
            "product_code": "0012345678905",
            "item_label": "0012345678905",
            "item_type": "PRODUCT",
            "is_discounted": False,
        })
        self.assertEqual(weight, {
            "observation_id": 2,
            "observation_date": "2026-12-18",
            "country_code": "FR",
            "currency": "EUR",
            "price_unit": "KILOGRAM",
            "price": "2.800",
            "product_code": None,
            "item_label": "en:tomatoes",
            "item_type": "CATEGORY",
            "is_discounted": True,
        })
        self.assertEqual(unknown_country["currency"], "SEK")
        self.assertIsNone(unknown_country["country_code"])
        self.assertIsNone(unknown_country["is_discounted"])

    def test_preserves_explicit_units_and_does_not_infer_category_unit(self):
        rows = [product(price_per="LITER"), product(id=2, type="CATEGORY", category_tag="en:apples")]
        observations = source.feed(lambda url: page(rows), TODAY)
        self.assertEqual([row["price_unit"] for row in observations], ["LITER", "UNSPECIFIED"])

    def test_excludes_marked_duplicates_and_older_observations(self):
        rows = [
            product(date="2026-11-21"),
            product(id=2, date="2026-11-20"),
            product(id=3, date="2026-12-20", duplicate_of=1),
            product(id=4, date="2026-12-20"),
        ]
        observations = source.feed(lambda url: page(rows), TODAY)
        self.assertEqual([row["observation_id"] for row in observations], [1, 4])

    def test_rejects_bad_dates_instead_of_filling_with_refresh_time(self):
        for bad_date in (None, "2026-12-21", "2026-11-31", "20261218", "2026-12-18T12:00:00Z"):
            with self.subTest(bad_date=bad_date), self.assertRaisesRegex(ValueError, "observation date"):
                source.feed(lambda url: page([product(date=bad_date)]), TODAY)

    def test_rejects_invalid_prices_instead_of_rounding_or_skipping(self):
        for invalid_price in (None, True, "6.19", 0, -1, float("nan"), float("inf"),
                              10_000_000_000, Decimal("0.000000001")):
            with self.subTest(invalid_price=invalid_price), self.assertRaisesRegex(ValueError, "price"):
                source.feed(lambda url: page([product(price=invalid_price)]), TODAY)

    def test_rejects_unexpected_payloads_and_repeated_ids(self):
        for payload in (None, {"items": None}, {"items": []}, {"items": [None]}, {"items": [product()] * 101}):
            with self.subTest(payload_type=type(payload)), self.assertRaises(ValueError):
                source.feed(lambda url: payload, TODAY)
        with self.assertRaisesRegex(ValueError, "repeated an observation ID"):
            source.feed(lambda url: page([product(), product()]), TODAY)

    def test_rejects_missing_currency_and_invalid_item_identifiers(self):
        for row in (product(currency=None), product(currency="usd"), product(product_code=123),
                    product(type="CATEGORY", category_tag="en:Alice@example.invalid")):
            with self.subTest(item_type=row["type"]), self.assertRaises(ValueError):
                source.feed(lambda url: page([row]), TODAY)

    def test_unicode_category_tags_match_the_history_grammar(self):
        records = [product(type="CATEGORY", category_tag=tag) for tag in
                   ("fr:café", "en:cafe\u0301", "ja:豆乳")]
        for row in records:
            observed, = source.feed(lambda url: page([row]), TODAY)
            self.assertEqual(observed["item_label"], row["category_tag"])
        for tag in ("en:\u0301cafe", "en:apples and pears", "en:cats🐈"):
            with self.assertRaisesRegex(ValueError, "category tag"):
                source.feed(lambda url: page([product(type="CATEGORY", category_tag=tag)]), TODAY)

    def test_unknown_units_and_unicode_country_expansions_are_not_published(self):
        for unit in ("CRATE", [], True, "PRODUCT"):
            with self.assertRaisesRegex(ValueError, "unsupported price unit"):
                source.feed(lambda url: page([product(price_per=unit)]), TODAY)
        for country in ("ß", "ſe", "uſ"):
            observed, = source.feed(lambda url: page([product(
                location={"osm_address_country_code": country})]), TODAY)
            self.assertIsNone(observed["country_code"])


if __name__ == "__main__":
    unittest.main()
