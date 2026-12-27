"""Bounded public grocery price observations from Open Food Facts Open Prices."""

from datetime import date, timedelta
from decimal import Decimal
import re
import unicodedata


HOST = "prices.openfoodfacts.org"
SOURCE_NAME = "Open Food Facts Open Prices"
SOURCE_URL = f"https://{HOST}/"
PAGE_SIZE = 100
WINDOW_DAYS = 30
FEED_URL = f"{SOURCE_URL}api/v1/prices?size={PAGE_SIZE}&order_by=-created"


def _price(value):
    if type(value) not in (int, float, Decimal):
        raise ValueError("Open Prices returned a nonnumeric price")
    amount = Decimal(str(value))
    if not amount.is_finite() or not 0 < amount < Decimal("10000000000"):
        raise ValueError("Open Prices returned a price outside the supported range")
    if amount != amount.quantize(Decimal("0.00000001")):
        raise ValueError("Open Prices returned a price above the supported precision")
    return format(amount, "f")


def _observation_date(value, today):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("Open Prices returned a missing or malformed observation date")
    try:
        observation_date = date.fromisoformat(value)
    except ValueError:
        raise ValueError("Open Prices returned an invalid observation date") from None
    if observation_date > today:
        raise ValueError("Open Prices returned a future observation date")
    return observation_date


def _item(record, item_type):
    if item_type == "PRODUCT":
        code = record.get("product_code")
        if not isinstance(code, str) or not re.fullmatch(r"[0-9]{1,32}", code):
            raise ValueError("Open Prices returned a missing or malformed product code")
        return code, code
    if item_type == "CATEGORY":
        tag = record.get("category_tag")
        slug = re.fullmatch(r"[a-z]{2,3}:(.{1,156})", tag) if isinstance(tag, str) else None
        if (slug is None or unicodedata.category(slug[1][0])[0] not in {"L", "N"}
                or any(char != "-" and unicodedata.category(char)[0] not in {"L", "M", "N"}
                       for char in slug[1])):
            raise ValueError("Open Prices returned a missing or malformed category tag")
        return None, tag
    raise ValueError("Open Prices returned an unsupported item type")


def feed(fetch, today):
    """Read one page and project only the fields suitable for price comparisons."""
    page = fetch(FEED_URL)
    if isinstance(page, dict) and page.get("error") is not None:
        raise ValueError("Open Prices returned an error with the observation page")
    items = page.get("items") if isinstance(page, dict) else None
    if not isinstance(items, list) or not 1 <= len(items) <= PAGE_SIZE:
        raise ValueError("Open Prices returned an invalid observation page")

    # Validate the source page before exclusions can conceal a truncated response.
    total = page.get("total")
    if (any(type(page.get(key)) is not int for key in ("page", "pages", "size", "total"))
            or page["page"] != 1 or page["size"] != PAGE_SIZE or total <= 0
            or page["pages"] != (total + PAGE_SIZE - 1) // PAGE_SIZE
            or len(items) != min(total, PAGE_SIZE)):
        raise ValueError("Open Prices returned inconsistent pagination")

    earliest_date = today - timedelta(days=WINDOW_DAYS - 1)
    observations = []
    observation_ids = set()
    for record in items:
        if not isinstance(record, dict):
            raise ValueError("Open Prices returned an invalid observation")
        duplicate = record.get("duplicate_of")
        if duplicate is not None:
            if type(duplicate) is not int or not 0 < duplicate < 2**63 or duplicate == record.get("id"):
                raise ValueError("Open Prices returned an invalid duplicate reference")
            continue
        observation_date = _observation_date(record.get("date"), today)
        if observation_date < earliest_date:
            continue

        observation_id = record.get("id")
        if type(observation_id) is not int or not 0 < observation_id < 2**63:
            raise ValueError("Open Prices returned an invalid observation ID")
        if observation_id in observation_ids:
            raise ValueError("Open Prices repeated an observation ID within the page")
        observation_ids.add(observation_id)

        currency = record.get("currency")
        if not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
            raise ValueError("Open Prices returned a missing or malformed currency code")
        item_type = record.get("type")
        code, label = _item(record, item_type)
        price_unit = record.get("price_per")
        if price_unit is None:
            price_unit = "PRODUCT" if item_type == "PRODUCT" else "UNSPECIFIED"
        elif price_unit not in ("KILOGRAM", "UNIT", "LITER"):
            raise ValueError("Open Prices returned an unsupported price unit")

        location = record.get("location")
        country = location.get("osm_address_country_code") if isinstance(location, dict) else None
        country_code = country.upper() if isinstance(country, str) and re.fullmatch(r"[A-Za-z]{2}", country) else None
        is_discounted = record.get("price_is_discounted")
        observations.append({
            "observation_id": observation_id,
            "observation_date": observation_date.isoformat(),
            "country_code": country_code,
            "currency": currency,
            "price_unit": price_unit,
            "price": _price(record.get("price")),
            "product_code": code,
            "item_label": label,
            "item_type": item_type,
            "is_discounted": is_discounted if isinstance(is_discounted, bool) else None,
        })
    return observations


SILVER_SQL = """
SELECT
  try_cast(get_json_object(record_json, '$.observation_id') AS BIGINT) AS observation_id,
  try_cast(get_json_object(record_json, '$.observation_date') AS DATE) AS observation_date,
  get_json_object(record_json, '$.country_code') AS country_code,
  get_json_object(record_json, '$.currency') AS currency,
  get_json_object(record_json, '$.price_unit') AS price_unit,
  try_cast(get_json_object(record_json, '$.price') AS DECIMAL(18,8)) AS price,
  get_json_object(record_json, '$.product_code') AS product_code,
  get_json_object(record_json, '$.item_label') AS item_label,
  get_json_object(record_json, '$.item_type') AS item_type,
  try_cast(get_json_object(record_json, '$.is_discounted') AS BOOLEAN) AS is_discounted,
  observed_at,
  snapshot_id,
  source_name,
  source_url
FROM {bronze}
"""

GOLD_SQL = """
SELECT
  observation_id, observation_date, country_code, currency, price_unit, price,
  product_code, item_label, item_type, is_discounted, observed_at, snapshot_id,
  source_name, source_url
FROM {silver}
WHERE observation_id IS NOT NULL
  AND observation_date IS NOT NULL
  AND price > 0
  AND currency IS NOT NULL
  AND price_unit IS NOT NULL
"""
