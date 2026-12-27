"""Build a privacy-minimized historical dataset from the public Open Prices export."""

import hashlib
from datetime import datetime, timezone
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


if __package__:
    from .refresh import decode_json, response_body
else:
    from refresh import decode_json, response_body


HOST = "huggingface.co"
DATASET = "openfoodfacts/open-prices"
SOURCE_NAME = "Open Food Facts Open Prices"
SOURCE_URL = f"https://{HOST}/datasets/{DATASET}"
EXPORT_URL = f"{SOURCE_URL}/resolve/main/prices.parquet"
PRIMARY_KEY = "observation_id"
COLUMNS = (
    "observation_id", "observation_date", "country_code", "currency", "price_unit", "price",
    "price_without_discount", "product_code", "item_label", "item_type", "is_discounted",
)

_FILE_HOSTS = frozenset({
    HOST, "us.aws.cdn.hf.co", "cdn-lfs.hf.co", "cdn-lfs.huggingface.co",
    "cdn-lfs-us-1.huggingface.co", "cas-bridge.xethub.hf.co",
})
_MAX_EXPORT_BYTES = 512 * 1024 * 1024
_MAX_METADATA_BYTES = 1024 * 1024


def _check_url(url, allowed_hosts):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname not in allowed_hosts
            or parsed.username is not None or parsed.password is not None
            or parsed.port not in (None, 443) or parsed.fragment):
        raise ValueError("Unexpected Open Prices export URL")


class _DatasetRedirect(HTTPRedirectHandler):
    def __init__(self, allowed_hosts):
        self.allowed_hosts = allowed_hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        _check_url(newurl, self.allowed_hosts)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _open(url, allowed_hosts, accept):
    _check_url(url, allowed_hosts)
    request = Request(url, headers={"Accept": accept, "User-Agent": "Retail-AI-Open-Prices-History/1.0"})
    return build_opener(_DatasetRedirect(allowed_hosts)).open(request, timeout=90)


def _metadata(url):
    with _open(url, {HOST}, "application/json") as response:
        body = response_body(response, _MAX_METADATA_BYTES)
    return decode_json(body)


def _export_revision():
    api_url = f"https://{HOST}/api/datasets/{DATASET}"
    details = _metadata(api_url)
    if not isinstance(details, dict):
        raise ValueError("Open Prices export has malformed dataset metadata")
    revision = details.get("sha")
    if not isinstance(revision, str) or not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("Open Prices export has no valid source revision")
    card = details.get("cardData")
    if not isinstance(card, dict) or card.get("license") != "odbl":
        raise ValueError("Open Prices export has an unexpected license")
    entries = _metadata(f"{api_url}/tree/{revision}")
    if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
        raise ValueError("Open Prices export has malformed file metadata")
    matching_files = [entry for entry in entries if entry.get("path") == "prices.parquet"]
    if len(matching_files) != 1:
        raise ValueError("Open Prices revision must contain one prices.parquet file")
    entry = matching_files[0]
    size = entry.get("size")
    lfs = entry.get("lfs")
    digest = lfs.get("oid") if isinstance(lfs, dict) else None
    if (type(size) is not int or not 0 < size <= _MAX_EXPORT_BYTES
            or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)):
        raise ValueError("Open Prices export has invalid file metadata")
    return revision, size, digest


def _download_export(path):
    try:
        revision, expected_size, expected_digest = _export_revision()
        url = f"{SOURCE_URL}/resolve/{revision}/prices.parquet"
        size = 0
        digest = hashlib.sha256()
        with _open(url, _FILE_HOSTS, "application/octet-stream") as response, path.open("xb") as output:
            while chunk := response.read(1024 * 1024):
                size += len(chunk)
                if size > expected_size:
                    raise ValueError("Open Prices export exceeded its published size")
                digest.update(chunk)
                output.write(chunk)
    except (URLError, TimeoutError) as exc:
        raise RuntimeError(f"Open Prices export request failed ({type(exc).__name__})") from None
    if size != expected_size or digest.hexdigest() != expected_digest:
        raise ValueError("Open Prices export did not match its published size and digest")
    return revision


_PROJECT_SQL = r"""
WITH fields AS (
  SELECT
    CAST(id AS BIGINT) AS observation_id,
    CAST(date AS DATE) AS observation_date,
    CASE WHEN regexp_full_match(location_osm_address_country_code, '[A-Za-z]{2}')
      THEN upper(location_osm_address_country_code) END AS country_code,
    CASE WHEN regexp_full_match(currency, '[A-Z]{3}') THEN currency END AS currency,
    CASE WHEN price_per IN ('KILOGRAM', 'UNIT', 'LITER') THEN price_per
      WHEN price_per IS NULL AND type = 'PRODUCT' THEN 'PRODUCT' END AS price_unit,
    CAST(price AS DECIMAL(18,8)) AS price,
    CAST(price_without_discount AS DECIMAL(18,8)) AS price_without_discount,
    CASE WHEN type = 'PRODUCT' AND regexp_full_match(product_code, '[0-9]{1,32}')
      THEN product_code END AS product_code,
    CASE WHEN type = 'CATEGORY' AND regexp_full_match(category_tag,
      '[a-z]{2,3}:[\p{L}\p{N}][\p{L}\p{M}\p{N}-]{0,155}') THEN category_tag END AS category_tag,
    CASE WHEN type IN ('PRODUCT', 'CATEGORY') THEN type END AS item_type,
    CAST(price_is_discounted AS BOOLEAN) AS is_discounted
  FROM raw_prices
  WHERE duplicate_of IS NULL
)
SELECT
  observation_id, observation_date, country_code, currency, price_unit, price,
  price_without_discount, product_code, COALESCE(product_code, category_tag) AS item_label,
  item_type, is_discounted
FROM fields
"""


def _project(raw_path, output_path):
    import duckdb

    config = {
        "threads": 2,
        "memory_limit": "384MB",
        "temp_directory": str(output_path.parent / "duckdb-tmp"),
    }
    with duckdb.connect(config=config) as connection:
        raw = connection.read_parquet(str(raw_path))
        # Inspect the physical fields before DuckDB can round identifiers, drop
        # barcode zeros, truncate timestamps or coerce integers to booleans.
        schema = dict(zip(raw.columns, map(str, raw.types)))
        required = {
            "id": "BIGINT", "duplicate_of": "BIGINT", "date": "DATE",
            "price_is_discounted": "BOOLEAN", "product_code": "VARCHAR",
            "category_tag": "VARCHAR", "type": "VARCHAR", "price_per": "VARCHAR",
            "currency": "VARCHAR", "location_osm_address_country_code": "VARCHAR",
        }
        if any(schema.get(key) != kind for key, kind in required.items()) or any(
            not schema.get(key, "").startswith("DECIMAL(")
            for key in ("price", "price_without_discount")
        ):
            raise ValueError("Open Prices export has incompatible observation column types")
        raw.create_view("raw_prices")
        connection.execute(f"CREATE TEMP TABLE observations AS {_PROJECT_SQL}")
        source_rows, duplicate_rows, unique_ids, invalid_ids, invalid_amounts = connection.execute("""
            SELECT count(*), count(duplicate_of), count(DISTINCT id),
                count(*) FILTER (WHERE id <= 0 OR duplicate_of <= 0 OR duplicate_of = id),
                count(*) FILTER (
                    WHERE duplicate_of IS NULL AND (price < 0 OR price_without_discount < 0
                        OR price <> CAST(price AS DECIMAL(18,8))
                        OR price_without_discount <> CAST(price_without_discount AS DECIMAL(18,8)))
                ) FROM raw_prices
        """).fetchall()[0]
        # Marked duplicates have their own source identity even though they are excluded.
        if unique_ids != source_rows or invalid_ids:
            raise ValueError("Open Prices export has invalid observation identifiers or duplicate references")
        metrics = connection.execute("""
            SELECT count(*), count(DISTINCT observation_id),
                   count(*) FILTER (WHERE observation_id <= 0),
                   min(observation_date), max(observation_date), count(DISTINCT currency),
                   count(DISTINCT country_code), count(*) FILTER (WHERE observation_date IS NULL),
                   count(*) FILTER (WHERE currency IS NULL), count(*) FILTER (WHERE item_label IS NULL),
                   count(*) FILTER (WHERE country_code IS NULL)
            FROM observations
        """).fetchall()[0]
        (rows, distinct_ids, invalid_rows, first, last, currencies, countries, missing_dates,
         missing_currencies, missing_items, missing_countries) = metrics
        if not rows or rows != source_rows - duplicate_rows or distinct_ids != rows or invalid_rows or invalid_amounts:
            raise ValueError("Open Prices export has invalid observation identifiers, counts, or amounts")
        connection.sql("SELECT * FROM observations ORDER BY observation_id").write_parquet(
            str(output_path), compression="zstd",
        )
    return {
        "source_rows": source_rows,
        "source_marked_duplicates": duplicate_rows,
        "rows": rows,
        "min_date": first.isoformat() if first else None,
        "max_date": last.isoformat() if last else None,
        "currencies": currencies,
        "countries": countries,
        "missing_dates": missing_dates,
        "missing_currencies": missing_currencies,
        "missing_item_labels": missing_items,
        "missing_countries": missing_countries,
    }


def build(path):
    """Write a canonically ordered Parquet and return the upstream revision and coverage diagnostics."""
    as_of = datetime.now(timezone.utc).date()
    path = Path(path)
    with TemporaryDirectory(prefix="open-prices-", dir=path.parent) as directory:
        raw_path = Path(directory) / "prices.parquet"
        projected_path = Path(directory) / "observations.parquet"
        revision = _download_export(raw_path)
        diagnostics = _project(raw_path, projected_path)
        if diagnostics["max_date"] and diagnostics["max_date"] > as_of.isoformat():
            raise ValueError("Open Prices export contains future observation dates")
        projected_path.replace(path)
    return {"source_revision": revision, **diagnostics}
