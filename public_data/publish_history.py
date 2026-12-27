"""Publish validated public Parquet batches to an incremental Delta history table."""

import hashlib
import json
import os
import re
import stat
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, build_opener

if __package__:
    from . import history, refresh
else:
    import history
    import refresh


MAX_BYTES = 200 * 1024 * 1024
MAX_ROWS = 5_000_000
VOLUME = "history_ingress"
TABLE = "observations"
MARKER = "Public history v1"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}")


def identifier(value):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError("Unexpected public history identifier")
    return value


def sql_contract():
    columns = tuple(map(identifier, history.COLUMNS))
    primary_key = identifier(history.PRIMARY_KEY)
    if (primary_key not in columns or len(set(columns)) != len(columns)
            or {"history_id", "ingested_at", "source_revision"} & set(columns)):
        raise ValueError("Invalid public history column contract")
    return columns, primary_key


def file_evidence(data, *, snapshot=None):
    metadata = os.fstat(data.fileno())
    size = metadata.st_size
    if not stat.S_ISREG(metadata.st_mode) or not 12 <= size <= MAX_BYTES:
        raise ValueError("Public Parquet batch is not a reviewed regular file or exceeds its size limit")
    if data.read(4) != b"PAR1":
        raise ValueError("Expected a Parquet file")
    data.seek(-4, 2)
    if data.read(4) != b"PAR1":
        raise ValueError("Incomplete Parquet file")
    data.seek(0)
    digest = hashlib.sha256()
    seen = 0
    while block := data.read(1024 * 1024):
        seen += len(block)
        if seen > size:
            raise ValueError("Public Parquet file size changed while checking its digest")
        digest.update(block)
        if snapshot is not None:
            snapshot.write(block)
    if seen != size or os.fstat(data.fileno()).st_mtime_ns != metadata.st_mtime_ns:
        raise ValueError("Public Parquet file changed while checking its digest")
    data.seek(0)
    return size, digest.hexdigest()


def file_digest(path):
    with refresh.open_staged(path) as data:
        return file_evidence(data)[1]


def files_request(method, remote, local=None, *, expected_digest=None):
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN")
    if host != refresh.WORKSPACE or not token:
        raise ValueError("Expected the authorized workspace credentials")
    target = host + "/api/2.0/fs/files" + remote
    headers = {"Authorization": "Bearer " + token}
    opener = build_opener(refresh.NoRedirect())
    if local is None:
        with opener.open(Request(target, method=method, headers=headers), timeout=45):
            return
    # Keep the upload independent of subsequent changes to the runner path.
    with refresh.open_staged(local) as data, tempfile.TemporaryFile() as payload:
        size, digest = file_evidence(data, snapshot=payload)
        payload.seek(0)
        if digest != expected_digest:
            raise ValueError("Public Parquet upload digest differs from the reviewed file")
        headers.update({"Content-Type": "application/octet-stream", "Content-Length": str(size)})
        with opener.open(Request(target, method=method, headers=headers, data=payload), timeout=90):
            return


def comparable_columns(columns, primary_key):
    metadata = set(getattr(history, "METADATA_COLUMNS", ()))
    comparable = tuple(name for name in columns if name != primary_key and name not in metadata)
    if not comparable or primary_key in metadata or not metadata <= set(columns):
        raise ValueError("Invalid history metadata contract")
    return comparable


def differences(columns):
    return " OR ".join(f"NOT (dst.{name} <=> src.{name})" for name in columns)


def merge_sql(table, staging, columns, primary_key):
    fields = (*columns, "history_id", "ingested_at", "source_revision")
    comparable = comparable_columns(columns, primary_key)
    changed = differences(comparable)
    updates = ", ".join(f"dst.{name} = src.{name}" for name in fields if name != primary_key)
    return f"""
MERGE INTO {table} dst USING (
    SELECT {', '.join(columns)}, :digest AS history_id,
           current_timestamp() AS ingested_at, :revision AS source_revision
    FROM {staging}
) src
ON dst.{primary_key} = src.{primary_key}
WHEN MATCHED AND ({changed}) THEN UPDATE SET {updates}
WHEN NOT MATCHED THEN INSERT ({', '.join(fields)})
    VALUES ({', '.join('src.' + name for name in fields)})
"""


def staged_history_proof(staging, primary_key):
    return f"""SELECT count(*), count(DISTINCT {primary_key}),
count_if({primary_key} IS NULL OR {primary_key} <= 0
    OR observation_date IS NULL
    OR observation_date > to_date(convert_timezone('UTC', CAST(current_timestamp() AS TIMESTAMP_NTZ)))
    OR price < 0 OR price_without_discount < 0)
FROM {staging}"""


def check_fetch_time(fetched_at):
    try:
        instant = datetime.fromisoformat(fetched_at)
    except (ValueError, TypeError):
        raise ValueError("Invalid public history fetch time") from None
    now = datetime.now(timezone.utc)
    if instant.utcoffset() != timedelta(0) or not now - timedelta(minutes=30) <= instant <= now:
        raise ValueError("Stale or invalid public history fetch time")


def publish(path, revision, expected_digest, expected_rows, fetched_at):
    check_fetch_time(fetched_at)
    columns, primary_key = sql_contract()
    if type(expected_rows) is not int or not 1 <= expected_rows <= MAX_ROWS:
        raise ValueError("Invalid certified history row count")
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or file_digest(path) != expected_digest:
        raise ValueError("Staged history file did not match the protected revision or digest")
    comparable = comparable_columns(columns, primary_key)
    attempt = os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"]
    if not re.fullmatch(r"[1-9][0-9]{0,19}-[1-9][0-9]{0,11}", attempt):
        raise ValueError("Unexpected GitHub run attempt")
    sql = refresh.statement
    schema = refresh.SCHEMA + "_history"
    catalog, namespace = map(identifier, schema.split("."))
    sql(f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT '{MARKER}'")
    owner = sql(
        f"SELECT comment FROM {catalog}.information_schema.schemata WHERE schema_name = :name",
        {"name": namespace},
    )
    if owner != [[MARKER]]:
        raise ValueError("Public schema does not have the expected ownership marker")

    table = f"{schema}.{TABLE}"
    volume = f"{schema}.{VOLUME}"
    sql(f"CREATE VOLUME IF NOT EXISTS {volume} COMMENT '{MARKER}'")
    volume_info = sql(
        f"SELECT comment, volume_type FROM {catalog}.information_schema.volumes "
        "WHERE volume_schema = :schema AND volume_name = :name",
        {"schema": namespace, "name": VOLUME},
    )
    if volume_info != [[MARKER, "MANAGED"]]:
        raise ValueError("Unrecognized public history ingress volume")
    table_info = sql(
        f"SELECT comment, data_source_format, table_type FROM {catalog}.information_schema.tables "
        "WHERE table_schema = :schema AND table_name = :name",
        {"schema": namespace, "name": TABLE},
    )
    if table_info and table_info != [[MARKER, "DELTA", "MANAGED"]]:
        raise ValueError("Unrecognized public history table")

    # Unique per workflow attempt. Avoid reuse after a partial or unacknowledged upload.
    remote = f"/Volumes/{catalog}/{namespace}/{VOLUME}/{attempt}-{expected_digest}.parquet"
    staging = f"read_files('{remote}', format => 'parquet')"
    files_request("PUT", remote, path, expected_digest=expected_digest)
    result = sql(staged_history_proof(staging, primary_key))
    if (len(result) != 1 or len(result[0]) != 3
            or not isinstance(result[0][0], str)
            or not re.fullmatch(r"[1-9][0-9]{0,6}", result[0][0])
            or int(result[0][0]) != expected_rows
            or result[0][0] != result[0][1] or result[0][2] != "0"):
        raise ValueError("Duplicate keys, out-of-budget rows, or invalid history observations")
    if table_info:
        matches = sql(f"""SELECT count(*), count(DISTINCT src.{primary_key})
FROM {staging} src
LEFT JOIN {table} dst ON src.{primary_key} = dst.{primary_key}""")
        if matches != [[result[0][0], result[0][0]]]:
            raise ValueError("Public history preflight found duplicate existing history keys")
    else:
        sql(f"""CREATE TABLE {table} USING DELTA COMMENT '{MARKER}' AS
SELECT {', '.join(columns)}, CAST(NULL AS STRING) AS history_id,
       CAST(NULL AS TIMESTAMP) AS ingested_at, CAST(NULL AS STRING) AS source_revision
FROM {staging} WHERE FALSE""")
    check_fetch_time(fetched_at)
    sql(merge_sql(table, staging, columns, primary_key),
        {"digest": expected_digest, "revision": revision})
    changed = differences(comparable)
    checks = sql(f"""SELECT count(*), count(DISTINCT src.{primary_key}),
count_if(dst.{primary_key} IS NULL OR ({changed}))
FROM {staging} src
LEFT JOIN {table} dst ON src.{primary_key} = dst.{primary_key}""")
    if checks != [[result[0][0], result[0][0], "0"]]:
        raise ValueError("History readback found differences")
    files_request("DELETE", remote)
    print(table, "reconciled", result[0][0], "source rows", flush=True)


def unique_receipt_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("Duplicate public history receipt field")
        fields[key] = value
    return fields


def main(command):
    path = Path(os.environ["RUNNER_TEMP"]) / "public-history.parquet"
    receipt = path.with_suffix(".json")
    revision = os.environ["GITHUB_SHA"]
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or os.environ["GITHUB_REF"] != "refs/heads/main":
        raise ValueError("Unexpected public history revision or branch")
    if command == "fetch":
        if any(item.exists() or item.is_symlink() for item in (path, receipt)):
            raise ValueError("Public history scratch file already exists")
        fetched_at = datetime.now(timezone.utc).isoformat()
        details = history.build(path)
        rows = details.get("rows")
        upstream_revision = details.get("source_revision")
        if (type(rows) is not int or not 1 <= rows <= MAX_ROWS
                or not isinstance(upstream_revision, str) or not re.fullmatch(r"[0-9a-f]{40}", upstream_revision)):
            raise ValueError("Invalid public history diagnostics")
        manifest = {"revision": revision, "digest": file_digest(path), "upstream_revision": upstream_revision,
                    "rows": rows, "fetched_at": fetched_at}
        refresh.stage_receipt(receipt, json.dumps(manifest).encode("utf-8"))
        print("Validated source batch rows", rows, flush=True)
        print("Upstream dataset revision", upstream_revision, flush=True)
    elif command == "publish":
        with refresh.open_staged(receipt) as stream:
            raw_manifest = stream.read(513)
        if len(raw_manifest) > 512:
            raise ValueError("Unverified public history manifest")
        refresh.verify_fetch_digest(raw_manifest, "FETCH_HISTORY_SHA256")
        manifest = json.loads(raw_manifest, object_pairs_hook=unique_receipt_fields)
        if (not isinstance(manifest, dict) or set(manifest) != {"revision", "digest", "upstream_revision", "rows", "fetched_at"}
                or manifest["revision"] != revision or not isinstance(manifest["digest"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", manifest["digest"])
                or type(manifest["rows"]) is not int or not 1 <= manifest["rows"] <= MAX_ROWS
                or not isinstance(manifest["upstream_revision"], str)
                or not re.fullmatch(r"[0-9a-f]{40}", manifest["upstream_revision"])):
            raise ValueError("Unverified public history manifest")
        publish(path, revision, manifest["digest"], manifest["rows"], manifest["fetched_at"])
        print("Published history from upstream dataset revision", manifest["upstream_revision"], flush=True)
    else:
        raise ValueError("Expected fetch or publish")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except HTTPError as error:
        sys.exit(f"Public history request returned HTTP {error.code}")
    except (KeyError, OSError, ValueError, TypeError, IndexError, RuntimeError) as error:
        sys.exit(f"Public history refresh stopped ({type(error).__name__})")
