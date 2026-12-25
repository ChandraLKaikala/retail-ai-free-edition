"""Stage one public observation window, then publish via the existing SQL warehouse."""
import hashlib
import json
import math
import os
import re
import stat
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

if __package__:
    from . import source
else:
    import source

SCHEMA = "workspace.retail_public"
WORKSPACE = "https://dbc-11dcf304-ed66.cloud.databricks.com"
WAREHOUSE = "0b79d2324706010c"
SQL_POLL_BUDGET_SECONDS = 120
SQL_REQUEST_TIMEOUT_SECONDS = 40
SQL_POLL_INTERVAL_SECONDS = 3
MAX_ROWS = 100
MAX_SIZE = 900_000
MARKER = "Public source window v1 " + source.HOST
BRONZE = """
SELECT explode(from_json(payload, 'array<string>')) AS record_json,
       observed_at, snapshot_id, source_name, source_url, source_revision
FROM (SELECT * FROM {table} ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
"""
# Compare the proposed window and both typed projections before making it visible.
QUALITY = """SELECT (SELECT count(*) FROM {p}bronze), (SELECT count(*) FROM {p}silver), count(*),
       (count(*) = count(DISTINCT observation_id) AND count(*) = (SELECT count(*) FROM {p}silver)
        AND min(price) > 0 AND count(observation_date) = count(*)) AS valid FROM {p}gold"""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def encode(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def open_staged(path):
    """Only consume ordinary runner files. Avoid following links or waiting on pipes."""
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular public staging file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    handle = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(handle).st_mode):
            raise ValueError("Expected a regular public staging file")
        return os.fdopen(handle, "rb")
    except BaseException:
        os.close(handle)
        raise


def decode_json(data, *, parse_float=float):
    def unique_object(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("Duplicate public JSON field")
            result[key] = value
        return result

    def reject_constant(_value):
        raise ValueError("Nonfinite public JSON number")

    def finite_float(raw):
        value = parse_float(raw)
        if ((isinstance(value, float) and not math.isfinite(value))
                or (isinstance(value, Decimal) and not value.is_finite())):
            reject_constant(raw)
        return value

    return json.loads(data, parse_float=finite_float, object_pairs_hook=unique_object,
                      parse_constant=reject_constant)


def response_body(response, limit):
    data = response.read(limit + 1)
    lengths = response.headers.get_all("Content-Length", [])
    if (response.status != 200 or len(data) > limit
            or lengths and (len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0])
                            or int(lengths[0]) != len(data))):
        raise ValueError("Unexpected response status or size")
    return data


def request_json(request, limit, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS, parse_float=float):
    with build_opener(NoRedirect()).open(request, timeout=timeout) as response:
        data = response_body(response, limit)
        return decode_json(data, parse_float=parse_float)


def fetch(url):
    if url != source.FEED_URL:
        raise ValueError("Unexpected public endpoint")
    return request_json(Request(url, headers={
        "User-Agent": "DatabricksFreeEditionStudy/1.0 (github.com/ChandraLKaikala/retail-ai-free-edition)",
        "Accept": "application/json",
    }), 8_000_000, parse_float=Decimal)


def pack(rows):
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
        raise ValueError("Missing or oversized observation window")
    if any(not isinstance(row, dict) or not row for row in rows):
        raise ValueError("Missing record")
    records = sorted(map(encode, rows))
    payload = encode(records)
    if len(set(records)) != len(records) or len(payload) > MAX_SIZE:
        raise ValueError("Duplicate record or excessive payload")
    return payload


def statement(sql, params=None):
    if os.environ.get("DATABRICKS_HOST", "").rstrip("/") != WORKSPACE or not os.getenv("DATABRICKS_TOKEN"):
        raise ValueError("Expected the bound workspace and its protected credentials")

    def api(path, body=None, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS):
        return request_json(Request(WORKSPACE + "/api/2.0/sql/statements" + path,
            data=encode(body).encode() if body else None,
            headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"],
                     "Content-Type": "application/json"}), 2_000_000, timeout=timeout)

    result = api("", {"warehouse_id": WAREHOUSE, "statement": sql,
                      "parameters": [{"name": key, "value": value} for key, value in (params or {}).items()],
                      "wait_timeout": "20s", "on_wait_timeout": "CONTINUE", "row_limit": 20})
    sid = result["statement_id"]
    if not isinstance(sid, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", sid):
        raise ValueError("Unexpected statement ID")
    terminal = False
    try:
        deadline = time.monotonic() + SQL_POLL_BUDGET_SECONDS
        while result["status"]["state"] in {"PENDING", "RUNNING"}:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, SQL_POLL_INTERVAL_SECONDS))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            result = api("/" + sid, timeout=min(remaining, SQL_REQUEST_TIMEOUT_SECONDS))
            if result.get("statement_id") != sid:
                raise RuntimeError("Warehouse polling returned a different statement identity")
        state = result["status"]["state"]
        terminal = state in {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
        if terminal and time.monotonic() >= deadline:
            raise RuntimeError("Warehouse statement returned after the polling deadline.")
        if state == "SUCCEEDED" and result["status"].get("error") is not None:
            raise RuntimeError("Warehouse statement returned contradictory terminal evidence.")
        if not terminal:
            raise RuntimeError(
                f"Warehouse statement {sid} did not finish. Verify its final state before retrying."
            )
    finally:
        if not terminal:
            # A cancellation request can race a commit. It does not attest rollback.
            # The cancel endpoint can return an empty body.
            cancel = Request(WORKSPACE + "/api/2.0/sql/statements/" + sid + "/cancel",
                headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"]},
                method="POST")
            try:
                with build_opener(NoRedirect()).open(cancel, timeout=10):
                    pass
            except (OSError, ValueError):
                print(f"Could not confirm cancellation request for statement {sid}", file=sys.stderr)
    print("Warehouse statement", sid, state, flush=True)
    if state != "SUCCEEDED":
        raise RuntimeError("Warehouse execution failed. Inspect the statement in query history.")
    return complete_rows(result)


def complete_rows(response):
    error = "Warehouse result is incomplete. Inspect the statement in query history."
    manifest = response.get("manifest")
    data = response.get("result")
    if manifest is None:
        manifest = {}
    if data is None:
        data = {}
    if not isinstance(manifest, dict) or not isinstance(data, dict):
        raise RuntimeError(error)
    rows = data.get("data_array")
    if rows is None:
        rows = []
    if not isinstance(rows, list) or len(rows) > 20 or any(not isinstance(row, list) or not row for row in rows):
        raise RuntimeError(error)
    column_count = len(rows[0]) if rows else 0
    if any(len(row) != column_count or any(cell is not None and not isinstance(cell, str) for cell in row)
           for row in rows):
        raise RuntimeError(error)
    result_format = manifest.get("format")
    schema = manifest.get("schema")
    if "format" in manifest and result_format != "JSON_ARRAY":
        raise RuntimeError(error)
    if "schema" in manifest:
        declared = schema.get("column_count") if isinstance(schema, dict) else None
        if type(declared) is not int or declared < 0 or (rows and declared != column_count):
            raise RuntimeError(error)
    counts = ((manifest, "total_row_count", (len(rows),)),
              (manifest, "total_chunk_count", (1,) if rows else (0, 1)),
              (data, "row_count", (len(rows),)), (data, "row_offset", (0,)),
              (data, "chunk_index", (0,)))
    for source, name, expected in counts:
        value = source.get(name)
        if name in source and (type(value) is not int or value not in expected):
            raise RuntimeError(error)
    if (manifest.get("truncated") is not None and manifest["truncated"] is not False
            or data.get("external_links") not in (None, [])
            or any(data.get(name) is not None for name in ("next_chunk_index", "next_chunk_internal_link"))):
        raise RuntimeError(error)
    if "schema" in manifest and "columns" in schema:
        columns = schema["columns"]
        if (not isinstance(columns, list) or len(columns) != schema["column_count"]
                or any(not isinstance(column, dict) or ("position" in column and (
                    type(column["position"]) is not int or column["position"] != index))
                       for index, column in enumerate(columns))):
            raise RuntimeError("Warehouse result schema is incomplete. Inspect the statement in query history.")
    # One inline chunk can report its byte count in three places. The
    # service encoding may differ from a local JSON reserialization.
    sizes = [source[key] for source, key in ((manifest, "total_byte_count"), (data, "byte_count"))
             if key in source]
    if "chunks" in manifest:
        parts = manifest["chunks"]
        if not isinstance(parts, list) or len(parts) != manifest.get("total_chunk_count", int(bool(rows))):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
        if parts and (not isinstance(parts[0], dict)
                      or any(type(parts[0].get(key)) is not int or parts[0][key] != expected
                             for key, expected in (("chunk_index", 0), ("row_offset", 0), ("row_count", len(rows))))):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
        if parts and "byte_count" in parts[0]:
            sizes.append(parts[0]["byte_count"])
    if any(type(size) is not int or not 0 <= size < 2**63 or size != sizes[0] for size in sizes):
        raise RuntimeError("Warehouse inline byte counts are inconsistent.")
    return rows


def definitions(prefix):
    return {
        "bronze": BRONZE.format(table=prefix + "snapshots"),
        "silver": source.SILVER_SQL.format(bronze=prefix + "bronze"),
        "gold": source.GOLD_SQL.format(silver=prefix + "silver"),
    }


def preflight(params):
    candidate = """SELECT :payload AS payload, :id AS snapshot_id,
        CAST(:observed AS TIMESTAMP) AS observed_at, :name AS source_name,
        :url AS source_url, :revision AS source_revision"""
    views = ", ".join(f"{k} AS ({sql})" for k, sql in definitions("").items())
    return statement(f"WITH snapshots AS ({candidate}), {views} " + QUALITY.format(p=""), params)


def verify(result, count):
    if result != [[str(count), str(count), str(count), "true"]]:
        raise ValueError("Bronze, Silver and Gold projection checks failed")


def install():
    # Existing unrelated objects must never be replaced, even on a retry.
    statement(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT '{MARKER}'")
    owner = statement("SELECT comment FROM workspace.information_schema.schemata WHERE schema_name = :schema",
                      {"schema": SCHEMA.split(".")[1]})
    if owner != [[MARKER]]:
        raise ValueError("Public schema ownership marker missing")
    objects = definitions(SCHEMA + ".")
    expected = {"snapshots": MARKER}
    expected.update({key: MARKER + " " + digest(query) for key, query in objects.items()})
    current = statement("SELECT table_name, comment, table_type, data_source_format "
                        "FROM workspace.information_schema.tables WHERE table_schema = :schema",
                        {"schema": SCHEMA.split(".")[1]})
    installed = set()
    for row in current:
        if len(row) != 4:
            raise ValueError("Unrecognized object or view revision. Review migration before publishing.")
        name, comment, kind, storage_format = row
        known_type = ((kind, storage_format) == ("MANAGED", "DELTA") if name == "snapshots"
                      else kind == "VIEW" and storage_format in (None, "UNKNOWN_DATA_SOURCE_FORMAT"))
        if name in installed or name not in expected or expected[name] != comment or not known_type:
            raise ValueError("Unrecognized object or view revision. Review migration before publishing.")
        installed.add(name)
    if installed & objects.keys():
        current_views = statement("SELECT table_name, view_definition FROM workspace.information_schema.views "
                                  "WHERE table_schema = :schema", {"schema": SCHEMA.split(".")[1]})
        actual = sorted((row[0], row[1].strip()) for row in current_views
                        if len(row) == 2 and isinstance(row[0], str) and isinstance(row[1], str))
        expected_views = sorted((name, query.strip()) for name, query in objects.items() if name in installed)
        if len(actual) != len(current_views) or actual != expected_views:
            raise ValueError("Unrecognized or inaccessible public view definitions. Review migration before publishing.")
    if "snapshots" not in installed:
        statement(f"""CREATE TABLE {SCHEMA}.snapshots (
            snapshot_id STRING NOT NULL, observed_at TIMESTAMP NOT NULL, payload STRING NOT NULL,
            source_name STRING NOT NULL, source_url STRING NOT NULL, source_revision STRING NOT NULL
        ) USING DELTA COMMENT '{MARKER}'""")
    for key, query in objects.items():
        if key not in installed:
            statement(f"CREATE VIEW {SCHEMA}.{key} COMMENT '{expected[key]}' AS {query}")


def staged_window_digest(rows, observed, revision):
    return digest(encode([observed, revision, pack(rows)]))


def parameters(rows, observed, revision):
    if not re.fullmatch("[a-f0-9]{40}", revision):
        raise ValueError("Missing source commit")
    payload = pack(rows)
    return dict(id=digest(payload), observed=observed, payload=payload, revision=revision,
                name=source.SOURCE_NAME, url=source.SOURCE_URL)


def publish(rows, observed, revision):
    instant = datetime.fromisoformat(observed)
    now = datetime.now(timezone.utc)
    if instant.utcoffset() != timedelta(0) or not now - timedelta(minutes=30) <= instant <= now:
        raise ValueError("Stale or invalid fetch timestamp")
    params = parameters(rows, observed, revision)
    before = preflight(params)
    verify(before, len(rows))
    install()
    # Bootstrap and preflight may each wait on several warehouse statements.
    if instant < datetime.now(timezone.utc) - timedelta(minutes=30):
        raise ValueError("Stale fetch timestamp after warehouse setup")
    # One serialized writer. A retry with the same content does not create another window.
    statement(f"""INSERT INTO {SCHEMA}.snapshots
        SELECT :id, CAST(:observed AS TIMESTAMP), :payload, :name, :url, :revision
        WHERE NOT EXISTS (
          SELECT 1 FROM (SELECT snapshot_id, observed_at FROM {SCHEMA}.snapshots
                         ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
          WHERE snapshot_id = :id OR observed_at >= CAST(:observed AS TIMESTAMP)
        )""", params)
    after = statement(QUALITY.format(p=SCHEMA + "."))
    verify(after, len(rows))
    receipt = statement(f"""WITH recent AS (
        SELECT snapshot_id, payload, source_revision, observed_at, source_name, source_url
        FROM {SCHEMA}.snapshots ORDER BY observed_at DESC LIMIT 2
    )
    SELECT snapshot_id, sha2(payload, 256), source_revision, observed_at, source_name, source_url
    FROM recent WHERE observed_at = (SELECT max(observed_at) FROM recent)""")
    if (after != before or len(receipt) != 1 or len(receipt[0]) != 6
            or receipt[0][4:] != [params["name"], params["url"]]
            or receipt[0][:2] != [params["id"]] * 2
            or not re.fullmatch(r"[0-9a-f]{40}", receipt[0][2] or "")):
        raise ValueError("Current snapshot readback did not match the validated window")
    try:
        committed_at = datetime.fromisoformat(receipt[0][3])
    except (TypeError, ValueError):
        raise ValueError("Current snapshot readback has an invalid observation timestamp") from None
    if committed_at.utcoffset() != timedelta(0) or committed_at > datetime.now(timezone.utc):
        raise ValueError("Current snapshot readback has an invalid observation timestamp")
    # An unchanged replay can reuse the earlier receipt. A newer matching
    # payload belongs to another run, and an equal timestamp must identify us.
    if (committed_at > instant or (committed_at == instant and receipt[0][2] != revision)
            or any(row.get("observation_date", "") > committed_at.date().isoformat() for row in rows)):
        raise ValueError("Current snapshot readback did not match the originating window")
    print(SCHEMA, "snapshot", params["id"], "origin", receipt[0][2], receipt[0][3],
          "Bronze / Silver / Gold", *after[0][:3])


def stage_receipt(path, data):
    """Bind the exact in-memory bytes to the protected fetch step."""
    with path.open("xb") as stream:
        stream.write(data)
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as outputs:
        outputs.write(f"receipt_sha256={hashlib.sha256(data).hexdigest()}\n")


def verify_fetch_digest(data, name):
    if hashlib.sha256(data).hexdigest() != os.environ.get(name):
        raise ValueError("Staged receipt does not match its independent fetch digest")


def main(command):
    if command == "fetch":
        staged = os.getenv("RUNNER_TEMP")
        revision = os.getenv("GITHUB_SHA", "")
        if staged and (os.getenv("GITHUB_REF") != "refs/heads/main" or not re.fullmatch(r"[0-9a-f]{40}", revision)):
            raise ValueError("Unexpected source revision or branch")
        now = datetime.now(timezone.utc)
        rows = source.feed(fetch, now.date())
        payload = pack(rows)
        print(source.SOURCE_NAME, len(rows), "validated records", digest(payload))
        if staged:
            path = Path(staged) / "public-window.json"
            observed = now.isoformat()
            data = encode([observed, rows, revision, staged_window_digest(rows, observed, revision)])
            stage_receipt(path, data.encode("utf-8"))
    elif command == "publish":
        path = Path(os.environ["RUNNER_TEMP"]) / "public-window.json"
        with open_staged(path) as staged:
            receipt = staged.read(MAX_SIZE + 513)
        if len(receipt) > MAX_SIZE + 512:
            raise ValueError("Staged observation window exceeds its reviewed size bound")
        verify_fetch_digest(receipt, "FETCH_SNAPSHOT_SHA256")
        observed, rows, revision, expected_digest = decode_json(receipt)
        if expected_digest != staged_window_digest(rows, observed, revision):
            raise ValueError("Staged observation window does not match its receipt digest")
        if revision != os.environ["GITHUB_SHA"] or os.environ["GITHUB_REF"] != "refs/heads/main":
            raise ValueError("Unexpected source revision or branch")
        publish(rows, observed, revision)
    else:
        raise ValueError("Specify fetch or publish")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except HTTPError as exc:
        sys.exit(f"HTTP {exc.code} during public refresh")
    except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
        sys.exit(f"Public refresh stopped during {sys.argv[1:2]} ({type(exc).__name__})")
