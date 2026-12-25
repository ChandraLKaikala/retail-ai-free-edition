"""Repeatable, approval-gated money/stream refresh using existing v2 candidates.

Each invocation plans one bounded operation. It does not start/schedule a job or
change an existing stream. A normal native operator can repeat the same entry
point after each completed ingestion under a separately approved operating
procedure. Every source version interval, exact receipt and release predecessor
is recorded; a stale plan is never silently rebuilt or published.
"""

from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re

import retail_candidate_materialization as candidate
import retail_candidate_release as release

REFRESH_VERSION = "retail-candidate-refresh-v1"


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _code_hash():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _review(catalog, kind, head, receipt=None, plan=None, request=None, no_change=False):
    value = {"refresh_version": REFRESH_VERSION, "target_catalog": catalog, "candidate_kind": kind,
             "expected_head": head, "receipt": receipt, "candidate_plan": plan, "request": request,
             "status": "NO_SOURCE_OR_CONTRACT_CHANGE" if no_change else "READY_FOR_APPROVED_REFRESH",
             "persistent_mutations": False, "refresher_sha256": _code_hash(),
             "publisher_sha256": hashlib.sha256(Path(release.__file__).read_bytes()).hexdigest(),
             "source_interval": {"previous": head["frontier_sources"] if head else {},
                                 "current": receipt["sources"] if receipt else (head["frontier_sources"] if head else {})}}
    value["refresh_id"] = _digest(value)
    return value


def _current(spark, target_catalog, kind):
    head = release.read_release_head(spark, target_catalog, kind)
    if head is None or head["epoch"] == 0:
        return head, None
    resolved = release.resolve_candidate_release(spark, target_catalog, kind)
    if resolved["head"] != head:
        raise RuntimeError("Release changed while planning a refresh")
    return head, resolved["release"]


def _same_contract(receipt):
    try:
        candidate._validate_receipt(receipt)
    except (ValueError, FileNotFoundError):
        return False
    return True


def _same_sources(spark, receipt):
    return all(release.table_pin(spark, pin["table"]) == pin for pin in receipt["sources"].values())


def plan_money_refresh(spark, source_catalog, target_catalog, as_of_date):
    """Read-only planning for the next full historical Decimal generation.

    An unchanged source/contract/date returns NO_SOURCE_OR_CONTRACT_CHANGE,
    without creating another candidate or head epoch. A date change deliberately
    recomputes the date-dependent CLV/executive fields.
    """
    from retail_money_migration import run_money_dry_run, prepare_money_candidate
    if type(as_of_date) is not date or not isinstance(source_catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", source_catalog):
        raise ValueError("Use a valid source catalog and a fixed as-of date")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Candidate refresh requires an explicit UTC Spark session")
    head, current = _current(spark, target_catalog, "money")
    request = {"source_catalog": source_catalog, "as_of_date": as_of_date.isoformat()}
    old = current["plan"]["source_receipt"] if current else None
    if (old and old.get("as_of_date") == request["as_of_date"]
            and {p["table"].split(".")[0] for p in old["sources"].values()} == {source_catalog}
            and _same_contract(old) and _same_sources(spark, old)):
        if release.read_release_head(spark, target_catalog, "money") != head:
            raise RuntimeError("Release changed during no-change verification")
        return _review(target_catalog, "money", head, receipt=old, request=request, no_change=True)
    receipt = run_money_dry_run(spark, source_catalog, as_of_date)
    release._assert_frontier(receipt["sources"], head)
    plan = prepare_money_candidate(spark, receipt, target_catalog)
    if release.read_release_head(spark, target_catalog, "money") != head:
        raise RuntimeError("Release changed during money refresh planning")
    return _review(target_catalog, "money", head, receipt, plan, request)


def plan_stream_refresh(spark, source_catalog, target_catalog, start, end, as_of, source_revision):
    """Plan both raw-history adapters over the same version interval.

    Initial acceptance still requires a nonempty diagnostic event-time interval.
    Later refreshes may have no events in that window: late/revised records are
    detected through source Delta versions and the entire nonempty retained
    histories must still agree. Such a window is explicitly NO_SOURCE_EVIDENCE,
    never represented as observed event-time interval parity.
    """
    from retail_stream_reconciliation import SOURCE_SUFFIXES, closed_window, source_table, run_stream_dry_run
    closed_window(start, end, as_of)
    if as_of > datetime.now(timezone.utc) or not isinstance(source_revision, str) or not re.fullmatch(r"[0-9a-f]{40}", source_revision):
        raise ValueError("Use a non-future as-of and the exact reviewed Git revision")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Candidate refresh requires an explicit UTC Spark session")
    head, current = _current(spark, target_catalog, "stream")
    pins = {name: release.table_pin(spark, source_table(source_catalog, name)) for name in SOURCE_SUFFIXES}
    request = {"source_catalog": source_catalog, "start": start.isoformat(), "end": end.isoformat(),
               "as_of": as_of.isoformat(), "source_revision": source_revision}
    old = current["plan"]["source_receipt"] if current else None
    if (old and old["sources"] == pins and old.get("source_revision") == source_revision and _same_contract(old)):
        if release.read_release_head(spark, target_catalog, "stream") != head or not _same_sources(spark, old):
            raise RuntimeError("Source/release changed during no-change verification")
        return _review(target_catalog, "stream", head, receipt=old, request=request, no_change=True)
    release._assert_frontier(pins, head)
    outputs, receipt = run_stream_dry_run(spark, source_catalog, pins, start, end, as_of, source_revision,
                                          allow_empty_window=current is not None)
    plan = candidate.prepare_candidate_plan(outputs, receipt, target_catalog, "stream")
    if release.read_release_head(spark, target_catalog, "stream") != head:
        raise RuntimeError("Release changed during stream refresh planning")
    return _review(target_catalog, "stream", head, receipt, plan, request)


def apply_candidate_refresh(spark, review, approval_reference=None, opt_in=False):
    """Execute exactly the reviewed refresh; default returns a read-only plan.

    The publication head changes only after candidate readback and source fences.
    A partial candidate/manifest is retained. Retrying an acknowledged or lost-
    acknowledgement publication returns its existing head without rebuilding
    obsolete sources. A different predecessor requires a new explicit review.
    """
    if type(opt_in) is not bool:
        raise ValueError("opt_in must be an explicit boolean")
    if (not isinstance(review, dict) or review.get("refresh_version") != REFRESH_VERSION
            or review.get("refresh_id") != _digest({k: v for k, v in review.items() if k != "refresh_id"})
            or review.get("refresher_sha256") != _code_hash()
            or review.get("publisher_sha256") != hashlib.sha256(Path(release.__file__).read_bytes()).hexdigest()
            or review.get("status") not in {"NO_SOURCE_OR_CONTRACT_CHANGE", "READY_FOR_APPROVED_REFRESH"}
            or review.get("persistent_mutations") is not False):
        raise ValueError("Refresh review or implementation changed")
    catalog, kind = review["target_catalog"], review["candidate_kind"]
    release.release_locations(catalog, kind)
    receipt, request = review["receipt"], review["request"]
    expected = review["expected_head"]
    interval = {"previous": expected["frontier_sources"] if expected else {}, "current": receipt["sources"]}
    if (_digest(review["source_interval"]) != _digest(interval)
            or {pin["table"].split(".")[0] for pin in receipt["sources"].values()} != {request["source_catalog"]}
            or (kind == "money" and request["as_of_date"] != receipt["as_of_date"])
            or (kind == "stream" and request["source_revision"] != receipt["source_revision"])):
        raise ValueError("Refresh request or source interval differs from the reviewed sources")
    if review["status"] == "READY_FOR_APPROVED_REFRESH":
        plan = release._validate_plan(review["candidate_plan"])
        if (plan["candidate_kind"] != kind or plan["target_catalog"] != catalog
                or _digest(plan["source_receipt"]) != _digest(receipt)):
            raise ValueError("Refresh plan differs from its reviewed receipt or scope")
    elif review["candidate_plan"] is not None:
        raise ValueError("No-change review cannot include a materialization plan")
    if not opt_in:
        return {"status": "DRY_RUN", "review": review, "persistent_mutations": False}
    release._approval(approval_reference, opt_in)
    current = release.read_release_head(spark, catalog, kind)
    if review["status"] == "NO_SOURCE_OR_CONTRACT_CHANGE":
        if current != review["expected_head"] or not _same_contract(review["receipt"]) or not _same_sources(spark, review["receipt"]):
            raise RuntimeError("No-change receipt is stale")
        resolved = release.resolve_candidate_release(spark, catalog, kind)
        if (resolved["head"] != current or _digest(resolved["release"]["plan"]["source_receipt"]) != _digest(receipt)
                or not _same_sources(spark, receipt)
                or release.read_release_head(spark, catalog, kind) != current):
            raise RuntimeError("No-change receipt is stale")
        return {"status": "NO_SOURCE_OR_CONTRACT_CHANGE", "head": current, "persistent_mutations": False}
    # Retry after a successful pointer update: recover the exact persisted
    # release rather than requiring yesterday's raw sources to remain current.
    if current != expected and current is not None and current["epoch"] > 0:
        resolved = release.resolve_candidate_release(spark, catalog, kind)
        manifest = resolved["release"]
        if (manifest["plan"] == review["candidate_plan"]
                and manifest["preparation_approval_reference"] == approval_reference):
            operation = release._operation_plan(manifest, expected, "PUBLISH")
            return release.publish_candidate_release(spark, operation, approval_reference, True)
        raise RuntimeError("Refresh predecessor changed; review a new plan")
    if current != expected and not (expected is None and current is not None and current["epoch"] == 0):
        raise RuntimeError("Refresh predecessor changed; review a new plan")
    # A changed writer would otherwise create a different immutable plan
    # before the post-write comparison detects the mismatch.
    release._validate_plan(plan, current_code=True)
    if kind == "money":
        from retail_money_migration import prepare_money_candidate
        result = prepare_money_candidate(spark, receipt, catalog, approval_reference=approval_reference, opt_in=True)
    else:
        from retail_stream_reconciliation import run_stream_dry_run
        outputs, rebuilt = run_stream_dry_run(spark, request["source_catalog"], receipt["sources"],
                datetime.fromisoformat(request["start"]), datetime.fromisoformat(request["end"]),
                datetime.fromisoformat(request["as_of"]), request["source_revision"],
                allow_empty_window=receipt.get("refresh_window_policy") == "FULL_HISTORY_REQUIRED_WINDOW_MAY_BE_EMPTY")
        if rebuilt != receipt:
            raise RuntimeError("Stream refresh receipt changed after review")
        result = candidate.materialize_candidate(spark, outputs, receipt, catalog, "stream", approval_reference, True)
    if result["plan"] != review["candidate_plan"]:
        raise RuntimeError("Materialized refresh differs from its reviewed plan")
    # An initial interrupted attempt may have installed only the canonical empty
    # head. Preserve the original None predecessor in the operation identity.
    observed = release.read_release_head(spark, catalog, kind)
    operation = release.plan_candidate_release(spark, result["plan"], approval_reference, expected_head=observed)
    if observed != expected:
        if expected is not None or observed is None or observed["epoch"] != 0:
            raise RuntimeError("Refresh head changed during materialization")
        operation = release._operation_plan(operation["release"], expected, "PUBLISH")
    return release.publish_candidate_release(spark, operation, approval_reference, True)
