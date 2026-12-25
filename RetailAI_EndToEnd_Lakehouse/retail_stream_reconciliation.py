"""Read-only v2 reconciliation over pinned retained AvailableNow/Lakeflow events.

This module never changes a stream, checkpoint or serving table. Optional
materialization is a separate, explicitly approved isolated candidate operation.
The minute cohort selects orders with an event in [start,end), then compares all
retained revisions for those orders before evaluating their latest state.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from uuid import UUID

from retail_realtime_sales import (
    CANDIDATE_MONEY_COLUMNS, EVENT_PAYLOAD_COLUMNS, REVENUE_BASIS,
    STREAM_CONTRACT_VERSION, candidate_frames,
)
from retail_monetary_contract import CONTRACT_VERSION, AGGREGATE_SQL_TYPE

SOURCE_SUFFIXES = {
    "available_now": "retail_bronze.realtime_order_events",
    "lakeflow": "retail_realtime.orders_bronze_stream",
}


def closed_window(start, end, as_of):
    """An explicit closed, UTC-minute-aligned comparison interval, at most a day."""
    values = (start, end, as_of)
    if any(type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0) for value in values):
        raise ValueError("Use explicit timezone-aware UTC comparison timestamps")
    if any(value.second or value.microsecond for value in (start, end)):
        raise ValueError("Comparison bounds must align to whole UTC minutes")
    if not start < end <= as_of or end - start > timedelta(days=1):
        raise ValueError("Comparison interval must be closed, ordered and at most 24 hours")
    return start, end


def source_table(catalog, source):
    """Resolve a table name only for a reviewed raw-history source."""
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid Retail source catalog")
    if source not in SOURCE_SUFFIXES:
        raise ValueError("Unknown Retail source")
    return f"{catalog}.{SOURCE_SUFFIXES[source]}"


def source_pin(catalog, source, table_id, version):
    table = source_table(catalog, source)
    if type(version) is not int or not 0 <= version < 2**63:
        raise ValueError("Unknown Retail source or invalid Delta version")
    if not isinstance(table_id, str) or not UUID(table_id).int or str(UUID(table_id)) != table_id:
        raise ValueError("A canonical source Delta table UUID is required")
    return {"table": table, "table_id": table_id, "version": version}


def _read_pinned(spark, pin):
    detail = spark.sql(f"DESCRIBE DETAIL {pin['table']}").first()
    if detail is None or detail.format.lower() != "delta" or detail.id != pin["table_id"]:
        raise RuntimeError("Source Delta identity differs from the reviewed pin")
    return spark.read.option("versionAsOf", pin["version"]).table(pin["table"])


def _different(left, right):
    return left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count()


def compare_candidate_histories(available, lakeflow, start, end, as_of, *, allow_empty_window=False):
    """Actual Spark entry point shared by native dry-run and generated tests.

    Source ingestion metadata and exact duplicate file deliveries are excluded
    from business equality. Source payload differences, identity ambiguity, empty
    evidence, and incorrect candidate schemas fail; they never produce PASS.
    """
    from pyspark.sql import functions as F
    closed_window(start, end, as_of)
    if type(allow_empty_window) is not bool:
        raise ValueError("allow_empty_window must be an explicit boolean")
    available_frames, available_profile = candidate_frames(available)
    lakeflow_frames, lakeflow_profile = candidate_frames(lakeflow)
    # Preserve the validated UTC offsets through Python-to-Spark serialization.
    bounds = (start, end)
    def in_window(name):
        return (F.col(name) >= F.lit(bounds[0])) & (F.col(name) < F.lit(bounds[1]))
    cohort = (available.where(in_window("event_time")).select("order_id")
              .unionByName(lakeflow.where(in_window("event_time")).select("order_id")).distinct())
    has_window_evidence = bool(cohort.limit(1).count())
    if not has_window_evidence and not allow_empty_window:
        raise ValueError("NO_SOURCE_EVIDENCE: the closed interval has no source orders")
    if not has_window_evidence and not available.limit(1).count():
        raise ValueError("NO_SOURCE_EVIDENCE: an empty retained history cannot establish refresh parity")
    # String rendering compares the observed raw representation, before cents
    # conversion. Additive ingestion metadata cannot alter business equality.
    def payloads(frame):
        return (frame.join(cohort, "order_id", "inner")
                .select(*[F.col(name).cast("string").alias(name) for name in ("event_id", *EVENT_PAYLOAD_COLUMNS)])
                .distinct())
    if _different(payloads(available), payloads(lakeflow)):
        raise ValueError("INPUT_MISMATCH: retained cohort payloads differ")
    def all_payloads(frame):
        return frame.select(*[F.col(name).cast("string").alias(name)
                              for name in ("event_id", *EVENT_PAYLOAD_COLUMNS)]).distinct()
    if _different(all_payloads(available), all_payloads(lakeflow)):
        raise ValueError("HISTORY_MISMATCH: full historical candidate requires equivalent retained inputs")
    outputs = {}
    comparisons = {}
    for name in ("order_state", "minute_metrics"):
        left, right = available_frames[name], lakeflow_frames[name]
        if left.schema != right.schema or _different(left, right):
            raise ValueError(f"OUTPUT_MISMATCH: candidate {name} differs")
        money = CANDIDATE_MONEY_COLUMNS if name == "minute_metrics" else (
            "order_total", "discount_amount", "tax_amount", "recognized_gross_sales",
            "recognized_discounts", "recognized_taxes", "pre_refund_revenue",
        )
        for column in money:
            if left.schema[column].dataType.typeName() != "decimal":
                raise ValueError("Non-decimal candidate monetary output")
        nullable_money = "avg_pre_refund_order_value"
        nulls = left.agg(*[
            F.count(F.when(F.col(column).isNull(), 1)).alias(column)
            for column in money if column != nullable_money
        ]).first().asDict()
        if any(nulls.values()):
            raise ValueError("Candidate monetary overflow/null blocks reconciliation")
        # Full-history outputs are retained so a migration cannot silently fix
        # only future buckets. The window result is diagnostic evidence as well.
        outputs[name] = left
        comparisons[name] = {"rows": left.count(), "schema": left.schema.jsonValue(), "equal": True}
    window_metrics = outputs["minute_metrics"].where(in_window("event_minute"))
    comparisons["window"] = {"source_orders": cohort.count(), "metric_rows": window_metrics.count(),
                             "empty_output_reason": "Latest revisions may move an order outside the selected event-minute interval"}
    if not has_window_evidence:
        comparisons["window"]["interval_status"] = "NO_SOURCE_EVIDENCE"
        comparisons["window"]["empty_output_reason"] = "No event-time rows in this interval; nonempty full retained history was reconciled"
    return outputs, {"input_profiles": {"available_now": available_profile, "lakeflow": lakeflow_profile},
                     "comparisons": comparisons}


def run_stream_dry_run(spark, catalog, pins, start, end, as_of, source_revision, *, allow_empty_window=False):
    """No persistent writes; caller supplies exact source UUIDs/versions and code SHA.

    A successful receipt certifies only the compared pinned source versions.
    Current source heads are recorded and must stay unchanged during the run.
    Native authorization and a later approved reader cutover remain separate.
    """
    closed_window(start, end, as_of)
    if type(allow_empty_window) is not bool:
        raise ValueError("allow_empty_window must be an explicit boolean")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Native reconciliation requires an explicit UTC Spark session")
    if as_of > datetime.now(timezone.utc):
        raise ValueError("Native reconciliation as_of cannot be in the future")
    if not isinstance(source_revision, str) or not re.fullmatch(r"[0-9a-f]{40}", source_revision):
        raise ValueError("Record the exact reviewed Git source revision")
    if set(pins) != set(SOURCE_SUFFIXES):
        raise ValueError("Supply both reviewed retained-Bronze source pins")
    reviewed = {name: source_pin(catalog, name, pin["table_id"], pin["version"]) for name, pin in pins.items()}
    if any(reviewed[name] != pins[name] for name in reviewed):
        raise ValueError("Source pin points outside the reviewed Retail raw-history tables")
    if len({pin["table_id"] for pin in reviewed.values()}) != 2:
        raise ValueError("Parity requires two distinct source Delta identities")
    def heads():
        observed = {}
        for name, pin in reviewed.items():
            row = spark.sql(f"DESCRIBE HISTORY {pin['table']} LIMIT 1").first()
            version = getattr(row, "version", None)
            if type(version) is not int or not pin["version"] <= version < 2**63:
                raise RuntimeError("Invalid observed Delta source head")
            observed[name] = version
        return observed
    initial_heads = heads()
    source_frames = {name: _read_pinned(spark, pin) for name, pin in reviewed.items()}
    compare_options = {"allow_empty_window": True} if allow_empty_window is True else {}
    outputs, evidence = compare_candidate_histories(
        source_frames["available_now"], source_frames["lakeflow"], start, end, as_of, **compare_options,
    )
    from retail_candidate_materialization import output_content_evidence
    content = output_content_evidence(outputs)
    # Re-resolve names as well as versions so table replacement or advancing
    # history cannot be hidden by a cached/lazy DataFrame.
    for pin in reviewed.values():
        _read_pinned(spark, pin)
    if heads() != initial_heads:
        raise RuntimeError("Source head advanced during candidate reconciliation")
    modules = ("retail_realtime_sales.py", "retail_stream_reconciliation.py", "retail_monetary_contract.py",
               "retail_candidate_materialization.py")
    receipt = {
        "stream_contract": STREAM_CONTRACT_VERSION, "money_contract": CONTRACT_VERSION,
        "revenue_basis": REVENUE_BASIS, "aggregate_type": AGGREGATE_SQL_TYPE,
        "source_revision": source_revision,
        "module_sha256": {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest() for name in modules},
        "sources": reviewed, "observed_source_heads": initial_heads,
        "window_start": start.isoformat(), "window_end": end.isoformat(), "as_of": as_of.isoformat(),
        "runtime": {"spark_version": spark.version, "session_timezone": spark.conf.get("spark.sql.session.timeZone")},
        "candidate_outputs": {name: frame.schema.jsonValue() for name, frame in outputs.items()},
        "candidate_content": content,
        "persistent_mutations": False, "historical_precision_recovered": False,
        **({"refresh_window_policy": "FULL_HISTORY_REQUIRED_WINDOW_MAY_BE_EMPTY"} if allow_empty_window else {}),
        "status": "CANDIDATE_PARITY_VERIFIED_REQUIRES_NATIVE_MIGRATION_APPROVAL", **evidence,
    }
    receipt["receipt_sha256"] = hashlib.sha256(json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return outputs, receipt


def prepare_stream_candidate(spark, catalog, pins, start, end, as_of, source_revision,
                             target_catalog, expected_receipt=None,
                             approval_reference=None, opt_in=False):
    """Default read-only plan; actual preparation requires the approved receipt.

    The retained source versions are rebuilt and compared on every invocation.
    There is no saved DataFrame or trusted legacy net-revenue shortcut. Reuse the
    exact fixed window/as_of/source revision when approving the returned plan.
    """
    from retail_candidate_materialization import prepare_candidate_plan, materialize_candidate
    if type(opt_in) is not bool:
        raise ValueError("opt_in must be an explicit boolean")
    if opt_in and (expected_receipt is None or not approval_reference):
        raise PermissionError("Actual candidate preparation requires its approved receipt and approval reference")
    outputs, receipt = run_stream_dry_run(spark, catalog, pins, start, end, as_of, source_revision)
    if expected_receipt is not None and receipt != expected_receipt:
        raise RuntimeError("Stream candidate evidence changed after review")
    if not opt_in:
        return {"receipt": receipt, "plan": prepare_candidate_plan(outputs, receipt, target_catalog, "stream"),
                "persistent_mutations": False}
    return materialize_candidate(spark, outputs, receipt, target_catalog, "stream", approval_reference, opt_in=True)
