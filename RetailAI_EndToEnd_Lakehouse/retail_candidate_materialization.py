"""Explicitly approved, immutable Retail v2 candidate preparation only.

No active table, reader, catalog, checkpoint or resource is altered. Preparing a
plan is read-only. Materialization requires an already authorized isolated
catalog, an approval reference and opt_in=True. Partial candidates remain
unpublished; retries verify the original plan and every existing output before
continuing. There is deliberately no consumer cutover or deletion function.
"""

import hashlib
import json
from pathlib import Path
import re
from uuid import UUID, uuid4

CANDIDATE_SCHEMA = "retail_v2_candidates"
KINDS = ("stream", "money")
SOURCE_SCHEMAS = ("retail_bronze", "retail_silver", "retail_gold", "retail_monitoring", "retail_realtime")
CONTENT_SERIALIZATION = "spark-json-null-preserving-sorted-row-sha256-v1"


def _json(value):
    # Reject nested nonfinite evidence, including overflow parsed from 1e999,
    # before hashing a receipt or issuing any candidate query/write.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def frame_content_evidence(frame):
    """Bind exact values, nulls and duplicate multiplicity with bounded iteration.

    Spark computes one SHA-256 per complete JSON row, preserving explicit nulls.
    Only sorted 64-character digests reach the driver, iterated without collecting
    the result set. Spark still performs a full scan/sort, and client memory can
    include the largest streamed partition: measure native cost before approval.
    No RDD, DataFrame.toJSON or Python UDF is required on serverless/Connect.
    """
    from pyspark.sql import functions as F
    if frame.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Content evidence requires an explicit UTC Spark session")
    allowed = {"string", "boolean", "byte", "short", "integer", "long", "float", "double", "decimal", "date", "timestamp"}
    if not frame.columns or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in frame.columns):
        raise ValueError("Candidate content requires reviewed simple column names")
    if any(field.dataType.typeName() not in allowed for field in frame.schema):
        raise ValueError("Unreviewed complex/unsupported candidate content type")
    serialized = F.to_json(F.struct(*[F.col(name) for name in frame.columns]), {
        "ignoreNullFields": "false", "timeZone": "UTC",
        "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'", "dateFormat": "yyyy-MM-dd",
    })
    digests = frame.select(F.sha2(serialized, 256).alias("row_digest")).orderBy("row_digest")
    digest = hashlib.sha256((CONTENT_SERIALIZATION + "\n" + frame.schema.simpleString() + "\n").encode())
    rows = 0
    for row in digests.toLocalIterator():
        value = row.row_digest
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
            raise RuntimeError("Invalid candidate row fingerprint")
        digest.update(value.encode("ascii") + b"\n")
        rows += 1
    return {"serialization": CONTENT_SERIALIZATION, "rows": rows, "sha256": digest.hexdigest()}


def output_content_evidence(frames):
    return {name: frame_content_evidence(frame) for name, frame in sorted(frames.items())}


def _validate_receipt(receipt):
    if not isinstance(receipt, dict) or not isinstance(receipt.get("sources"), dict) or not receipt["sources"]:
        raise ValueError("A verified version-bound source receipt is required")
    payload = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
    if receipt.get("receipt_sha256") != _digest(payload):
        raise ValueError("Candidate receipt digest changed")
    for pin in receipt["sources"].values():
        if not isinstance(pin, dict) or set(pin) != {"table", "table_id", "version"}:
            raise ValueError("Candidate sources require exact table/UUID/version pins")
        table = pin["table"]
        if not isinstance(table, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
            raise ValueError("Unsafe pinned source identifier")
        if table.split(".")[1] not in SOURCE_SCHEMAS:
            raise ValueError("Candidate source is outside Retail project schemas")
        if type(pin["version"]) is not int or pin["version"] < 0 or not isinstance(pin["table_id"], str):
            raise ValueError("Invalid candidate source identity/version")
        if str(UUID(pin["table_id"])) != pin["table_id"]:
            raise ValueError("Candidate source UUID must be canonical")
    modules = receipt.get("module_sha256")
    if not isinstance(modules, dict) or not modules:
        raise ValueError("Candidate receipt must bind the reviewed module source")
    for name, digest in modules.items():
        if not isinstance(name, str) or not re.fullmatch(r"retail_[a-z0-9_]+\.py", name):
            raise ValueError("Unsafe candidate module name")
        if hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest() != digest:
            raise ValueError("Candidate module source changed after validation")
    if receipt.get("persistent_mutations") is not False:
        raise ValueError("Expected a completed read-only reconciliation receipt")


def prepare_candidate_plan(frames, receipt, target_catalog, candidate_kind):
    """Recheck content and return an exact-version plan; no persistent DDL/writes."""
    _validate_receipt(receipt)
    if candidate_kind not in KINDS:
        raise ValueError("Unknown Retail candidate kind")
    statuses = {"stream": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL",
                "money": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL"}
    if receipt.get("status") != statuses[candidate_kind]:
        raise ValueError("Candidate receipt does not certify completed reconciliation")
    if not isinstance(target_catalog, str) or not re.fullmatch(r"retail_demo_candidate_[a-z][a-z0-9_]{0,31}", target_catalog):
        raise ValueError("Use a separately authorized retail_demo_candidate_<suffix> catalog")
    if target_catalog in {pin["table"].split(".")[0] for pin in receipt["sources"].values()}:
        raise ValueError("Candidate outputs must be isolated from every source catalog")
    if not isinstance(frames, dict) or not frames:
        raise ValueError("Candidate output frames are required")
    if any(not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", name) for name in frames):
        raise ValueError("Unsafe candidate output identifier")
    if {"prepared", "complete"} & set(frames):
        raise ValueError("Reserved candidate receipt name")
    schemas = {name: frame.schema.jsonValue() for name, frame in sorted(frames.items())}
    if receipt.get("candidate_outputs") != schemas:
        raise ValueError("Candidate output set/schema differs from the validated receipt")
    if receipt.get("candidate_content") != output_content_evidence(frames):
        raise ValueError("Candidate output content differs from the validated receipt")
    # The actual writer source is part of the immutable plan as well as the
    # transformation module digests in the input receipt.
    plan = {"plan_version": "retail-isolated-candidate-v1", "candidate_kind": candidate_kind,
            "target_catalog": target_catalog, "target_schema": CANDIDATE_SCHEMA,
            "source_receipt": receipt, "writer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "output_schemas": schemas}
    plan_id = _digest(plan)
    prefix = f"{target_catalog}.{CANDIDATE_SCHEMA}.{candidate_kind}_{plan_id}"
    plan.update({"plan_id": plan_id, "tables": {name: prefix + "_" + name for name in sorted(frames)},
                 "prepared_table": prefix + "_prepared", "complete_table": prefix + "_complete",
                 "active_reader_changes": False, "checkpoint_changes": False})
    return plan


def _verify_sources(spark, receipt):
    for pin in receipt["sources"].values():
        detail = spark.sql(f"DESCRIBE DETAIL {pin['table']}").first()
        history = spark.sql(f"DESCRIBE HISTORY {pin['table']} LIMIT 1").first()
        if (detail is None or history is None or detail.format.lower() != "delta"
                or detail.id != pin["table_id"] or int(history.version) != pin["version"]):
            raise RuntimeError("Source identity/head changed; obtain a fresh approved candidate plan")


def _exists(spark, table):
    return spark.catalog.tableExists(table)


def _save_new(frame, table):
    # Use create-only SQL so the repository's conservative serverless writer
    # policy remains intact. A table collision must fail; no IF NOT EXISTS,
    # replacement, overwrite, append, merge or external location is allowed.
    if not re.fullmatch(
            r"retail_demo_candidate_[a-z][a-z0-9_]{0,31}\.retail_v2_candidates\."
            r"(?:stream|money)_[0-9a-f]{64}_[a-z][a-z0-9_]{0,47}", table):
        raise ValueError("Unsafe isolated candidate CTAS target")
    view = "retail_candidate_ctas_" + uuid4().hex
    # Spark Connect can defer name resolution; keep this owned session view
    # alive through the command's action, then remove only that exact view.
    frame.createTempView(view)
    try:
        frame.sparkSession.sql(f"CREATE TABLE {table} USING DELTA AS SELECT * FROM {view}").limit(1).collect()
    finally:
        frame.sparkSession.catalog.dropTempView(view)


def _verify_table(spark, table, expected):
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if detail is None or detail.format.lower() != "delta":
        raise RuntimeError("Candidate and receipt relations must be native Delta tables")
    actual = spark.table(table)
    # Delta persistence can relax Spark expression nullability. Names, order and
    # exact data types must match; bidirectional equality detects actual nulls.
    if actual.schema.simpleString() != expected.schema.simpleString() or actual.exceptAll(expected).limit(1).count() or expected.exceptAll(actual).limit(1).count():
        raise RuntimeError("Existing candidate contents differ; preserve evidence and use a reviewed new plan")


def _ensure_exact(spark, table, expected):
    if not _exists(spark, table):
        try:
            _save_new(expected, table)
        except Exception:
            # A concurrent identical writer or a lost acknowledgement may have
            # committed. Re-read exact contents; any other failure stays fatal.
            if not _exists(spark, table):
                raise
            _verify_table(spark, table, expected)
    _verify_table(spark, table, expected)


def _verify_approved_outputs(spark, plan):
    """Verify persisted values against approved evidence, not a lazy input frame."""
    for name, table in plan["tables"].items():
        detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
        if detail is None or detail.format.lower() != "delta":
            raise RuntimeError("Candidate outputs must be native Delta tables")
        actual = frame_content_evidence(spark.table(table))
        if actual != plan["source_receipt"]["candidate_content"][name]:
            raise RuntimeError("Persisted candidate differs from approved output content")


def verify_materialized_candidate(spark, frames, receipt, target_catalog, candidate_kind, approval_reference):
    """Read-only eligibility check; a COMPLETE row alone is never sufficient."""
    plan = prepare_candidate_plan(frames, receipt, target_catalog, candidate_kind)
    _verify_sources(spark, receipt)
    for status, table in (("PREPARED", plan["prepared_table"]), ("COMPLETE", plan["complete_table"])):
        if not _exists(spark, table):
            raise RuntimeError("Incomplete candidate has no reader eligibility")
        expected = spark.createDataFrame([(plan["plan_id"], status, _json(plan), approval_reference)],
                                          "plan_id string, status string, plan_json string, approval_reference string")
        _verify_table(spark, table, expected)
    for name, table in plan["tables"].items():
        if not _exists(spark, table):
            raise RuntimeError("Candidate output is missing")
        _verify_table(spark, table, frames[name])
    _verify_approved_outputs(spark, plan)
    _verify_sources(spark, receipt)
    return {"plan_id": plan["plan_id"], "status": "VERIFIED_REQUIRES_CONSUMER_CUTOVER_APPROVAL",
            "reader_cutover_performed": False}


def materialize_candidate(spark, frames, receipt, target_catalog, candidate_kind,
                          approval_reference=None, opt_in=False):
    """Create only isolated immutable candidates after separate native approval.

    An approval string is an audit reference, not a grant of permissions. The
    caller must have explicit operator approval for this particular native run.
    Failures preserve partial output and never write a COMPLETE receipt. A retry
    may reuse only an identical PREPARED plan and exactly matching output tables.
    """
    if opt_in is not True or not isinstance(approval_reference, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9 :/_#.-]{7,159}", approval_reference):
        raise PermissionError("Separate native approval reference and opt_in=True are required")
    plan = prepare_candidate_plan(frames, receipt, target_catalog, candidate_kind)
    _verify_sources(spark, receipt)
    # If a name exists without its exact immutable preparation receipt, its
    # ownership is unproven and no write is attempted.
    if not _exists(spark, plan["prepared_table"]) and any(
            _exists(spark, table) for table in [*plan["tables"].values(), plan["complete_table"]]):
        raise RuntimeError("Unowned candidate name collision blocks preparation")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{CANDIDATE_SCHEMA}")
    prepared = spark.createDataFrame([(plan["plan_id"], "PREPARED", _json(plan), approval_reference)],
                                     "plan_id string, status string, plan_json string, approval_reference string")
    _ensure_exact(spark, plan["prepared_table"], prepared)
    for name, table in plan["tables"].items():
        _ensure_exact(spark, table, frames[name])
    _verify_approved_outputs(spark, plan)
    _verify_sources(spark, receipt)
    # COMPLETE is the only eligible candidate marker. It proves the exact
    # pinned outputs, not that future source heads will remain unchanged.
    completed = spark.createDataFrame([(plan["plan_id"], "COMPLETE", _json(plan), approval_reference)],
                                      "plan_id string, status string, plan_json string, approval_reference string")
    _ensure_exact(spark, plan["complete_table"], completed)
    return {"plan": plan, "status": "ISOLATED_CANDIDATE_COMPLETE",
            "approval_reference": approval_reference, "reader_cutover_performed": False}
