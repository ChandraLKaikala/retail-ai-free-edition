"""Fenced publication and rollback for isolated, immutable Retail v2 candidates.

Planning and resolution are read-only. Persistent operations require explicit
approval and opt-in and are confined to the existing candidate namespace. A
single Delta head selects a complete immutable release; readers pin its output
versions. Source advancement invalidates a *new* publication, but does not make
an already published historical release unreadable. No active serving relation,
checkpoint, schedule, catalog or resource is altered here.
"""

import hashlib
import json
from pathlib import Path
import re
from uuid import UUID, uuid4

import retail_candidate_materialization as candidate

RELEASE_VERSION = "retail-candidate-release-v1"
HEAD_SCHEMA = "candidate_kind string, epoch long, state_json string"
MANIFEST_SCHEMA = "release_id string, manifest_json string"
MAX_METADATA_BYTES = 2_000_000
MAX_EPOCH = 2**63 - 1


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _sha(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _catalog(value):
    if not isinstance(value, str) or not re.fullmatch(r"retail_demo_candidate_[a-z][a-z0-9_]{0,31}", value):
        raise ValueError("Use an authorized isolated retail_demo_candidate_<suffix> catalog")
    return value


def release_locations(target_catalog, candidate_kind):
    _catalog(target_catalog)
    if candidate_kind not in candidate.KINDS:
        raise ValueError("Unknown Retail candidate kind")
    return {"head_table": f"{target_catalog}.{candidate.CANDIDATE_SCHEMA}.{candidate_kind}_release_head"}


def _release_table(target_catalog, kind, release_id):
    release_locations(target_catalog, kind)
    if not _sha(release_id):
        raise ValueError("Invalid release identity")
    return f"{target_catalog}.{candidate.CANDIDATE_SCHEMA}.{kind}_{release_id}_release"


def _approval(reference, opt_in):
    if opt_in is not True or not isinstance(reference, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9 :/_#.-]{7,159}", reference):
        raise PermissionError("Separate native approval reference and opt_in=True are required")


def _validate_table(table):
    if not isinstance(table, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
        raise ValueError("Unsafe Delta identifier")


def _pin_valid(pin):
    if not isinstance(pin, dict) or set(pin) != {"table", "table_id", "version"}:
        raise ValueError("Expected exact table, UUID and Delta version")
    _validate_table(pin["table"])
    if type(pin["version"]) is not int or not 0 <= pin["version"] <= MAX_EPOCH:
        raise ValueError("Invalid Delta version")
    if (not isinstance(pin["table_id"], str) or not UUID(pin["table_id"]).int
            or str(UUID(pin["table_id"])) != pin["table_id"]):
        raise ValueError("Invalid canonical Delta identity")
    return pin


def table_pin(spark, table):
    # Validate the identifier before any metadata statement is executed.
    _validate_table(table)
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    observed = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if detail is None or history is None or observed is None or detail.format.lower() != "delta":
        raise RuntimeError("Release relations must be native Delta tables")
    if observed.id != detail.id or observed.format.lower() != "delta":
        raise RuntimeError("Release relation identity changed while pinning")
    return _pin_valid({"table": table, "table_id": detail.id, "version": history.version})


def _one(spark, pin, columns):
    _pin_valid(pin)
    if table_pin(spark, pin["table"])["table_id"] != pin["table_id"]:
        raise RuntimeError("Release relation identity changed")
    frame = spark.read.option("versionAsOf", pin["version"]).table(pin["table"])
    if frame.columns != columns:
        raise RuntimeError("Unexpected release metadata schema")
    rows = frame.limit(2).collect()
    if len(rows) != 1:
        raise RuntimeError("Release metadata must contain exactly one row")
    row = rows[0].asDict()
    if table_pin(spark, pin["table"])["table_id"] != pin["table_id"]:
        raise RuntimeError("Release relation identity changed while reading metadata")
    if len(_json(row).encode()) > MAX_METADATA_BYTES:
        raise RuntimeError("Release metadata exceeds its bounded reader budget")
    return row


def _validate_sources(sources):
    if not isinstance(sources, dict) or not sources:
        raise ValueError("A nonempty source frontier is required")
    for name, pin in sources.items():
        if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", name):
            raise ValueError("Invalid source frontier key")
        _pin_valid(pin)
        if pin["table"].split(".")[1] not in candidate.SOURCE_SCHEMAS:
            raise ValueError("Source frontier is outside Retail schemas")


def _validate_plan(plan, current_code=False):
    base_keys = {"plan_version", "candidate_kind", "target_catalog", "target_schema", "source_receipt", "writer_sha256", "output_schemas"}
    derived_keys = {"plan_id", "tables", "prepared_table", "complete_table", "active_reader_changes", "checkpoint_changes"}
    if not isinstance(plan, dict) or set(plan) != base_keys | derived_keys:
        raise ValueError("Unexpected candidate plan contract")
    release_locations(plan["target_catalog"], plan["candidate_kind"])
    if (plan["plan_version"] != "retail-isolated-candidate-v1"
            or plan["target_schema"] != candidate.CANDIDATE_SCHEMA
            or plan["active_reader_changes"] is not False or plan["checkpoint_changes"] is not False
            or not _sha(plan["writer_sha256"]) or _digest({k: plan[k] for k in base_keys}) != plan["plan_id"]):
        raise ValueError("Candidate plan digest or isolation contract changed")
    receipt = plan["source_receipt"]
    if not isinstance(receipt, dict) or receipt.get("receipt_sha256") != _digest({k: v for k, v in receipt.items() if k != "receipt_sha256"}):
        raise ValueError("Candidate source receipt digest changed")
    _validate_sources(receipt.get("sources"))
    if plan["target_catalog"] in {p["table"].split(".")[0].lower() for p in receipt["sources"].values()}:
        raise ValueError("Release target must remain isolated from sources")
    expected_status = {"money": "REQUIRES_REVIEW_AND_NATIVE_CUTOVER_APPROVAL", "stream": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL"}
    if receipt.get("status") != expected_status[plan["candidate_kind"]] or receipt.get("persistent_mutations") is not False:
        raise ValueError("Candidate receipt is not a completed read-only reconciliation")
    if plan["candidate_kind"] == "money":
        from retail_money_migration import MONEY_INPUTS, OUTPUT_KEYS
        names = {*OUTPUT_KEYS, *("bronze_" + name for name in MONEY_INPUTS)}
    else:
        names = {"order_state", "minute_metrics"}
    if (set(plan["tables"]) != names or set(plan["output_schemas"]) != names
            or receipt.get("candidate_outputs") != plan["output_schemas"]
            or set(receipt.get("candidate_content", {})) != names):
        raise ValueError("Release must contain the complete candidate output contract")
    prefix = f"{plan['target_catalog']}.{candidate.CANDIDATE_SCHEMA}.{plan['candidate_kind']}_{plan['plan_id']}"
    if (plan["tables"] != {name: prefix + "_" + name for name in sorted(names)}
            or plan["prepared_table"] != prefix + "_prepared" or plan["complete_table"] != prefix + "_complete"):
        raise ValueError("Candidate plan contains an unowned output name")
    for content in receipt["candidate_content"].values():
        if (not isinstance(content, dict) or set(content) != {"serialization", "rows", "sha256"}
                or content["serialization"] != candidate.CONTENT_SERIALIZATION
                or type(content["rows"]) is not int or content["rows"] < 0 or not _sha(content["sha256"])):
            raise ValueError("Invalid candidate content evidence")
    if current_code:
        candidate._validate_receipt(receipt)
        if plan["writer_sha256"] != hashlib.sha256(Path(candidate.__file__).read_bytes()).hexdigest():
            raise ValueError("Candidate writer changed after preparation")
    return plan


def _marker(spark, pin, plan, status, approval_reference):
    row = _one(spark, pin, ["plan_id", "status", "plan_json", "approval_reference"])
    if row != {"plan_id": plan["plan_id"], "status": status, "plan_json": _json(plan), "approval_reference": approval_reference}:
        raise RuntimeError("Candidate marker is incomplete, duplicated or belongs to another plan")


def validate_release_manifest(manifest):
    keys = {"release_version", "candidate_kind", "target_catalog", "plan", "prepared_pin", "complete_pin", "outputs", "preparation_approval_reference", "release_id"}
    if not isinstance(manifest, dict) or set(manifest) != keys:
        raise ValueError("Unexpected candidate release manifest")
    if manifest["release_version"] != RELEASE_VERSION or manifest["release_id"] != _digest({k: v for k, v in manifest.items() if k != "release_id"}):
        raise ValueError("Candidate release manifest digest changed")
    plan = _validate_plan(manifest["plan"])
    if manifest["candidate_kind"] != plan["candidate_kind"] or manifest["target_catalog"] != plan["target_catalog"]:
        raise ValueError("Candidate release scope changed")
    _approval(manifest["preparation_approval_reference"], True)
    for label in ("prepared", "complete"):
        if _pin_valid(manifest[label + "_pin"])["table"] != plan[label + "_table"]:
            raise ValueError("Candidate marker pin differs from its plan")
    if set(manifest["outputs"]) != set(plan["tables"]):
        raise ValueError("Candidate release has missing/extra outputs")
    for name, binding in manifest["outputs"].items():
        if not isinstance(binding, dict) or set(binding) != {"table", "table_id", "version", "schema", "content"}:
            raise ValueError("Unexpected release output binding")
        _pin_valid({key: binding[key] for key in ("table", "table_id", "version")})
        if (binding["table"] != plan["tables"][name] or binding["schema"] != plan["output_schemas"][name]
                or binding["content"] != plan["source_receipt"]["candidate_content"][name]):
            raise ValueError("Release output differs from approved candidate evidence")
    if len(_json(manifest).encode()) > MAX_METADATA_BYTES:
        raise ValueError("Candidate release exceeds metadata budget")
    return manifest


def relation_sql(binding):
    pin = _pin_valid({key: binding[key] for key in ("table", "table_id", "version")})
    return f"{pin['table']} VERSION AS OF {pin['version']}"


def _verify_release(spark, manifest, full_content=False):
    validate_release_manifest(manifest)
    for label in ("prepared", "complete"):
        pin = manifest[label + "_pin"]
        if table_pin(spark, pin["table"]) != pin:
            raise RuntimeError("Immutable candidate marker changed after publication")
        _marker(spark, pin, manifest["plan"], label.upper(), manifest["preparation_approval_reference"])
    for binding in manifest["outputs"].values():
        pin = {key: binding[key] for key in ("table", "table_id", "version")}
        if table_pin(spark, pin["table"]) != pin:
            raise RuntimeError("Immutable candidate output changed after publication")
        if full_content:
            frame = spark.read.option("versionAsOf", pin["version"]).table(pin["table"])
            # Stored nullability may relax; the row digest binds exact data types
            # and values and deliberately does not encode nullable metadata.
            if candidate.frame_content_evidence(frame) != binding["content"]:
                raise RuntimeError("Persisted release content differs from approved evidence")
            if table_pin(spark, pin["table"]) != pin:
                raise RuntimeError("Candidate output changed while verifying release content")
    return manifest


def parse_release_head(row, pin):
    _pin_valid(pin)
    if row.get("candidate_kind") not in candidate.KINDS or type(row.get("epoch")) is not int or not 0 <= row["epoch"] <= pin["version"]:
        raise RuntimeError("Invalid candidate release head")
    try:
        state = json.loads(row["state_json"])
    except (ValueError, TypeError) as exc:
        raise RuntimeError("Invalid candidate release head JSON") from exc
    keys = {"release_id", "release_table", "operation_id", "frontier_sources", "action", "approval_reference"}
    if not isinstance(state, dict) or set(state) != keys or _json(state) != row["state_json"]:
        raise RuntimeError("Invalid candidate release head state")
    kind = row["candidate_kind"]
    catalog = pin["table"].split(".")[0]
    if pin["table"] != release_locations(catalog, kind)["head_table"]:
        raise RuntimeError("Candidate release head scope changed")
    if row["epoch"] == 0:
        if state != _initial_state():
            raise RuntimeError("Invalid initial release head")
    else:
        if (not _sha(state["release_id"]) or not _sha(state["operation_id"])
                or state["release_table"] != _release_table(catalog, kind, state["release_id"])
                or state["action"] not in {"PUBLISH", "ROLLBACK"}):
            raise RuntimeError("Invalid published release head")
        _validate_sources(state["frontier_sources"])
        _approval(state["approval_reference"], True)
    return {**pin, "candidate_kind": kind, "epoch": row["epoch"], **state}


def _initial_state():
    return {"release_id": None, "release_table": None, "operation_id": None, "frontier_sources": {}, "action": "INITIAL", "approval_reference": None}


def read_release_head(spark, target_catalog, candidate_kind, version=None):
    table = release_locations(target_catalog, candidate_kind)["head_table"]
    if not spark.catalog.tableExists(table):
        if version is not None:
            raise RuntimeError("Recorded release head is unavailable")
        return None
    observed = table_pin(spark, table)
    pin = dict(observed)
    if version is not None:
        if type(version) is not int or not 0 <= version <= observed["version"]:
            raise ValueError("Invalid recorded release head Delta version")
        pin["version"] = version
    row = _one(spark, pin, ["candidate_kind", "epoch", "state_json"])
    result = parse_release_head(row, pin)
    if result["candidate_kind"] != candidate_kind or table_pin(spark, table) != observed:
        raise RuntimeError("Candidate release head changed while reading")
    return result


def validate_head_manifest(head, manifest):
    """Bind a selected manifest to this catalog, kind and source high-water marks."""
    if (manifest["candidate_kind"] != head["candidate_kind"]
            or manifest["target_catalog"] != head["table"].split(".")[0]
            or manifest["release_id"] != head["release_id"]):
        raise ValueError("Release head and manifest scope differ")
    sources = manifest["plan"]["source_receipt"]["sources"]
    if head["action"] == "PUBLISH":
        if head["frontier_sources"] != sources:
            raise ValueError("Published source frontier differs from manifest")
    else:
        # Rollback selects older content but retains the later source frontier.
        _assert_frontier(head["frontier_sources"], {"epoch": head["epoch"], "frontier_sources": sources})


def _load_manifest(spark, head):
    if head is None or head["epoch"] == 0:
        raise RuntimeError("No complete candidate release is published")
    pin = table_pin(spark, head["release_table"])
    if pin["version"] != 0:
        raise RuntimeError("Immutable release manifest was modified")
    row = _one(spark, pin, ["release_id", "manifest_json"])
    try:
        manifest = json.loads(row["manifest_json"])
    except (ValueError, TypeError) as exc:
        raise RuntimeError("Invalid candidate release manifest JSON") from exc
    validate_release_manifest(manifest)
    if (row["release_id"] != head["release_id"] or manifest["release_id"] != head["release_id"]
            or _json(manifest) != row["manifest_json"] or table_pin(spark, pin["table"]) != pin):
        raise RuntimeError("Release manifest identity/content changed")
    validate_head_manifest(head, manifest)
    return manifest


def resolve_candidate_release(spark, target_catalog, candidate_kind):
    """Pin one published generation without requiring frozen raw source heads.

    This verifies immutable marker/output identities and versions, not a new
    historical recomputation on every bounded consumer query. Publication and
    rollback perform the full approved-content scan before changing the head.
    """
    head = read_release_head(spark, target_catalog, candidate_kind)
    manifest = _verify_release(spark, _load_manifest(spark, head))
    if read_release_head(spark, target_catalog, candidate_kind) != head:
        raise RuntimeError("Candidate release changed while resolving reader bindings")
    return {"head": head, "release": manifest, "bindings": manifest["outputs"]}


def plan_candidate_release(spark, plan, preparation_approval_reference, expected_head=None):
    """Read-only: validate a COMPLETE candidate and bind output UUIDs/versions."""
    _validate_plan(plan, current_code=True)
    _approval(preparation_approval_reference, True)
    candidate._verify_sources(spark, plan["source_receipt"])
    catalog, kind = plan["target_catalog"], plan["candidate_kind"]
    current = read_release_head(spark, catalog, kind)
    if current != expected_head:
        raise RuntimeError("Release head differs from the explicitly reviewed predecessor")
    _assert_publication_eligible(plan, current)
    manifest = {"release_version": RELEASE_VERSION, "candidate_kind": kind, "target_catalog": catalog,
                "plan": plan, "prepared_pin": table_pin(spark, plan["prepared_table"]),
                "complete_pin": table_pin(spark, plan["complete_table"]),
                "outputs": {}, "preparation_approval_reference": preparation_approval_reference}
    for name, table in plan["tables"].items():
        manifest["outputs"][name] = {**table_pin(spark, table), "schema": plan["output_schemas"][name],
                                    "content": plan["source_receipt"]["candidate_content"][name]}
    manifest["release_id"] = _digest(manifest)
    _verify_release(spark, manifest, full_content=True)
    candidate._verify_sources(spark, plan["source_receipt"])
    if read_release_head(spark, catalog, kind) != current:
        raise RuntimeError("Release head changed during preparation")
    return _operation_plan(manifest, current, "PUBLISH")


def _assert_frontier(sources, head):
    _validate_sources(sources)
    if head is None or head["epoch"] == 0:
        return
    previous = head["frontier_sources"]
    if set(sources) != set(previous) or any(
            sources[name]["table"] != old["table"] or sources[name]["table_id"] != old["table_id"]
            or sources[name]["version"] < old["version"] for name, old in previous.items()):
        raise RuntimeError("Source regression/replacement requires a separately reviewed migration")


def _assert_publication_eligible(plan, head):
    receipt = plan["source_receipt"]
    _assert_frontier(receipt["sources"], head)
    policy = receipt.get("refresh_window_policy")
    if policy is not None:
        if (plan["candidate_kind"] != "stream"
                or policy != "FULL_HISTORY_REQUIRED_WINDOW_MAY_BE_EMPTY"
                or head is None or head["epoch"] == 0):
            raise RuntimeError("An empty-window refresh policy requires an already published stream release")


def _operation_plan(manifest, head, action, rollback_from=None):
    plan = {"operation_version": RELEASE_VERSION, "action": action, "release": manifest,
            "expected_head": head, "rollback_from": rollback_from,
            "publisher_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    plan["operation_id"] = _digest(plan)
    return plan


def plan_candidate_rollback(spark, target_catalog, candidate_kind, recorded_head):
    """Read-only rollback plan from an exact previously published head receipt.

    Delta head history must still contain the supplied version and exact table
    UUID. A never-published orphan manifest is not a rollback destination.
    """
    current = read_release_head(spark, target_catalog, candidate_kind)
    if current is None or current["epoch"] == 0 or not isinstance(recorded_head, dict):
        raise RuntimeError("Rollback needs current and recorded published release heads")
    previous = read_release_head(spark, target_catalog, candidate_kind, version=recorded_head.get("version"))
    if (previous != recorded_head or previous["table_id"] != current["table_id"]
            or previous["epoch"] == 0 or previous["epoch"] >= current["epoch"]):
        raise RuntimeError("Rollback receipt is not an earlier publication of this head")
    manifest = _verify_release(spark, _load_manifest(spark, previous), full_content=True)
    if read_release_head(spark, target_catalog, candidate_kind) != current:
        raise RuntimeError("Release head changed while planning rollback")
    return _operation_plan(manifest, current, "ROLLBACK", previous)


def _create_new(spark, frame, table):
    if not re.fullmatch(r"retail_demo_candidate_[a-z][a-z0-9_]{0,31}\.retail_v2_candidates\.(stream|money)_(release_head|[0-9a-f]{64}_release)", table):
        raise ValueError("Unsafe isolated release target")
    view = "retail_release_ctas_" + uuid4().hex
    frame.createTempView(view)
    try:
        spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT * FROM {view}").limit(1).collect()
    finally:
        spark.catalog.dropTempView(view)


def _initialize(spark, catalog, kind):
    table = release_locations(catalog, kind)["head_table"]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{candidate.CANDIDATE_SCHEMA}")
    frame = spark.createDataFrame([(kind, 0, _json(_initial_state()))], HEAD_SCHEMA)
    try:
        _create_new(spark, frame, table)
    except Exception:
        if not spark.catalog.tableExists(table):
            raise
    return read_release_head(spark, catalog, kind)


def _store_manifest(spark, manifest):
    table = _release_table(manifest["target_catalog"], manifest["candidate_kind"], manifest["release_id"])
    frame = spark.createDataFrame([(manifest["release_id"], _json(manifest))], MANIFEST_SCHEMA)
    if not spark.catalog.tableExists(table):
        try:
            _create_new(spark, frame, table)
        except Exception:
            if not spark.catalog.tableExists(table):
                raise
    pin = table_pin(spark, table)
    if pin["version"] != 0 or _one(spark, pin, ["release_id", "manifest_json"]) != {
            "release_id": manifest["release_id"], "manifest_json": _json(manifest)}:
        raise RuntimeError("Unowned/corrupt immutable release manifest collision")
    return table


def publish_candidate_release(spark, operation, approval_reference=None, opt_in=False):
    """Apply a reviewed PUBLISH/ROLLBACK plan with one conditional Delta update.

    A successful call returns the exact head receipt needed for later rollback.
    Retries accept only their own operation already visible at the head. A stale
    writer never retries against a newer predecessor automatically. Partial and
    orphan tables remain intact and cannot become reader-selected without CAS.
    """
    _approval(approval_reference, opt_in)
    keys = {"operation_version", "action", "release", "expected_head", "rollback_from", "publisher_sha256", "operation_id"}
    if (not isinstance(operation, dict) or set(operation) != keys or operation["operation_version"] != RELEASE_VERSION
            or operation["operation_id"] != _digest({k: v for k, v in operation.items() if k != "operation_id"})
            or operation["publisher_sha256"] != hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
            or operation["action"] not in {"PUBLISH", "ROLLBACK"}):
        raise ValueError("Release operation plan/code changed")
    manifest = validate_release_manifest(operation["release"])
    catalog, kind = manifest["target_catalog"], manifest["candidate_kind"]
    expected = operation["expected_head"]
    current = read_release_head(spark, catalog, kind)
    if current is not None and current["operation_id"] == operation["operation_id"]:
        expected_epoch = (expected["epoch"] if expected is not None else 0) + 1
        expected_frontier = (manifest["plan"]["source_receipt"]["sources"] if operation["action"] == "PUBLISH"
                             else expected["frontier_sources"])
        if (current["release_id"] != manifest["release_id"] or current["approval_reference"] != approval_reference
                or current["epoch"] != expected_epoch or current["action"] != operation["action"]
                or current["frontier_sources"] != expected_frontier
                or (expected is not None and current["table_id"] != expected["table_id"])):
            raise RuntimeError("Published operation acknowledgement differs")
        _verify_release(spark, _load_manifest(spark, current), full_content=True)
        if read_release_head(spark, catalog, kind) != current:
            raise RuntimeError("Release head changed during acknowledgement recovery")
        return {"status": "PUBLISHED" if operation["action"] == "PUBLISH" else "ROLLED_BACK", "head": current,
                "release": manifest, "recovered_acknowledgement": True, "active_reader_changes": False}
    # An interrupted first publication may have created only the canonical
    # empty head. Retrying that same reviewed initial operation is safe; any
    # published epoch remains fenced and cannot be adopted automatically.
    if current != expected and not (expected is None and current is not None and current["epoch"] == 0):
        raise RuntimeError("Stale release writer: predecessor changed")
    if operation["action"] == "PUBLISH":
        if operation["rollback_from"] is not None:
            raise ValueError("A normal publication cannot contain a rollback receipt")
        _validate_plan(manifest["plan"], current_code=True)
        _assert_publication_eligible(manifest["plan"], current)
        candidate._verify_sources(spark, manifest["plan"]["source_receipt"])
    else:
        previous = operation["rollback_from"]
        if not isinstance(previous, dict) or plan_candidate_rollback(spark, catalog, kind, previous) != operation:
            raise RuntimeError("Recorded rollback destination changed")
    _verify_release(spark, manifest, full_content=True)
    if current is None:
        current = _initialize(spark, catalog, kind)
        if current["epoch"] != 0:
            raise RuntimeError("Another writer initialized and published this release head")
    if current["epoch"] == MAX_EPOCH:
        raise RuntimeError("Release head epoch exhausted")
    manifest_table = _store_manifest(spark, manifest)
    if operation["action"] == "PUBLISH":
        candidate._verify_sources(spark, manifest["plan"]["source_receipt"])
    _verify_release(spark, manifest)
    if read_release_head(spark, catalog, kind) != current:
        raise RuntimeError("Release head changed before conditional publication")
    frontier = manifest["plan"]["source_receipt"]["sources"] if operation["action"] == "PUBLISH" else current["frontier_sources"]
    state = {"release_id": manifest["release_id"], "release_table": manifest_table, "operation_id": operation["operation_id"],
             "frontier_sources": frontier, "action": operation["action"], "approval_reference": approval_reference}
    prior_state = {key: current[key] for key in _initial_state()}
    args = {"kind": kind, "epoch": current["epoch"], "old_state": _json(prior_state),
            "new_epoch": current["epoch"] + 1, "new_state": _json(state)}
    recovered_acknowledgement = False
    try:
        spark.sql(f"UPDATE {current['table']} SET epoch = :new_epoch, state_json = :new_state "
                  "WHERE candidate_kind = :kind AND epoch = :epoch AND state_json = :old_state", args=args).limit(1).collect()
    except Exception:
        after = read_release_head(spark, catalog, kind)
        if after is None or after["operation_id"] != operation["operation_id"]:
            raise
        recovered_acknowledgement = True
    after = read_release_head(spark, catalog, kind)
    if (after is None or after["table_id"] != current["table_id"] or after["epoch"] != current["epoch"] + 1
            or any(after[key] != value for key, value in state.items())):
        raise RuntimeError("Conditional release publication lost its predecessor fence")
    return {"status": "PUBLISHED" if operation["action"] == "PUBLISH" else "ROLLED_BACK", "head": after,
            "release": manifest, "recovered_acknowledgement": recovered_acknowledgement, "active_reader_changes": False}
