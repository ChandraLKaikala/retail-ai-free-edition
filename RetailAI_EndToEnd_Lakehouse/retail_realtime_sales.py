"""Shared order-state and minute-sales definitions for both Retail consumers."""

EVENT_PAYLOAD_COLUMNS = (
    "order_id", "customer_id", "store_id", "event_time", "channel",
    "order_total", "discount_amount", "tax_amount", "status", "source",
)


def order_state_rank(alias):
    return f"ROW_NUMBER() OVER (PARTITION BY {alias}.order_id ORDER BY {alias}.event_time DESC, {alias}.event_id DESC)"


def order_net_revenue(alias):
    return f"ROUND({alias}.order_total - {alias}.discount_amount, 2)"


def minute_sales_fields(alias):
    return f"""
        COUNT({alias}.order_id) AS order_count, COUNT(DISTINCT {alias}.customer_id) AS unique_customers,
        ROUND(SUM({alias}.order_total), 2) AS gross_sales, ROUND(SUM({alias}.discount_amount), 2) AS discounts,
        ROUND(SUM({alias}.net_revenue), 2) AS revenue, ROUND(AVG({alias}.net_revenue), 2) AS avg_order_value
    """


def managed_minute_query():
    return f"""
        WITH events AS (
            SELECT event_id, order_id, customer_id, store_id, event_time, channel,
                   order_total, discount_amount, tax_amount, order_status AS status, source,
                   MAX(_pipeline_ingested_at) AS last_ingested_at
            FROM orders_silver_stream
            GROUP BY event_id, order_id, customer_id, store_id, event_time, channel,
                     order_total, discount_amount, tax_amount, order_status, source
        ), identities AS (
            SELECT event_id, COUNT(*) AS variants
            FROM events GROUP BY event_id
        ), ranked AS (
            SELECT e.*, {order_state_rank("e")} AS candidate,
                   {order_net_revenue("e")} AS net_revenue
            FROM events e INNER JOIN identities i USING (event_id)
            WHERE assert_true(i.variants = 1, 'Conflicting payloads share a Retail event ID') IS NULL
        )
        SELECT date_trunc('minute', f.event_time) AS event_minute, f.channel,
               {minute_sales_fields("f")}, MAX(f.last_ingested_at) AS last_updated
        FROM ranked f WHERE candidate = 1
        GROUP BY date_trunc('minute', f.event_time), f.channel
    """


# The original functions above remain the active v1 contract until an approved
# historical migration. Both retained-Bronze candidate adapters call the v2
# functions below; neither reads the legacy Silver net_revenue calculation.
STREAM_CONTRACT_VERSION = "retail-status-pre-refund-v2"
REVENUE_BASIS = "USD; tax-exclusive; pre-refund; non-Cancelled latest orders"
VALID_ORDER_STATUSES = ("Processing", "Shipped", "Completed", "Cancelled", "Returned")
CANDIDATE_MONEY_COLUMNS = (
    "gross_sales", "discounts", "taxes", "pre_refund_revenue",
    "avg_pre_refund_order_value",
)


def validate_candidate_history(history):
    """Fail closed on ambiguous identities, invalid money or missing contracts.

    Actions collect only aggregate counts, never event payloads. Exact duplicate
    event payloads are harmless. Different latest payloads at the same order
    timestamp are not ordered by lexical event ID: the source has no revision
    sequence proving which one is later, so a candidate cannot be published.
    """
    from decimal import Decimal, localcontext
    from pyspark.sql import functions as F, Window
    from retail_monetary_contract import (
        MAX_AGGREGATE, money_is_valid_sql, money_sql, observed_decimal_sql,
    )
    required = {"event_id", *EVENT_PAYLOAD_COLUMNS}
    if not required <= set(history.columns):
        raise ValueError("Missing required retained order-event columns")
    if history.schema["event_time"].dataType.typeName() != "timestamp":
        raise ValueError("Candidate event_time must be a Spark TIMESTAMP")
    if history.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Candidate reconciliation requires an explicit UTC Spark session")
    invalid = {}
    for name in ("event_id", "order_id", "customer_id", "store_id", "source"):
        invalid[name] = ~F.coalesce(F.length(F.trim(F.col(name))) > 0, F.lit(False))
    invalid["event_time"] = F.col("event_time").isNull()
    invalid["channel"] = ~F.coalesce(F.col("channel").isin("web", "mobile", "store"), F.lit(False))
    invalid["status"] = ~F.coalesce(F.col("status").isin(*VALID_ORDER_STATUSES), F.lit(False))
    stats = [F.count(F.lit(1)).alias("input_rows")]
    for name in ("order_total", "discount_amount", "tax_amount"):
        invalid[name] = ~F.expr(money_is_valid_sql(name, positive=name == "order_total"))
        stats.extend((
            F.count(F.when(F.expr(observed_decimal_sql(name)) != F.expr(money_sql(name)), 1)).alias(name + "_rounded_rows"),
            F.max(F.expr(money_sql(name))).cast("string").alias(name + "_max_converted"),
        ))
    invalid["discount_exceeds_total"] = F.expr(
        f"{observed_decimal_sql('discount_amount')} > {observed_decimal_sql('order_total')}"
    )
    if "currency" in history.columns:
        invalid["currency"] = ~F.coalesce(F.col("currency") == "USD", F.lit(False))
    stats.extend(F.count(F.when(value, 1)).alias(name + "_invalid") for name, value in invalid.items())
    profile = history.agg(*stats).first().asDict()
    errors = {name: count for name, count in profile.items() if name.endswith("_invalid") and count}
    if errors:
        raise ValueError(f"Stream candidate rejected input counts: {errors}")
    with localcontext() as context:
        context.prec = 60
        for name in ("order_total", "discount_amount", "tax_amount"):
            bound = Decimal(profile[name + "_max_converted"] or "0") * profile["input_rows"]
            if bound > MAX_AGGREGATE:
                raise ValueError("Stream candidate exceeds the reviewed aggregate capacity")
    events = history.select("event_id", *EVENT_PAYLOAD_COLUMNS).distinct()
    if events.groupBy("event_id").count().where("count > 1").limit(1).count():
        raise ValueError("Conflicting payloads share a Retail event ID")
    latest = events.withColumn("_latest_time", F.max("event_time").over(Window.partitionBy("order_id")))
    latest_payloads = (latest.where(F.col("event_time") == F.col("_latest_time"))
                       .select(*EVENT_PAYLOAD_COLUMNS).distinct())
    if latest_payloads.groupBy("order_id").count().where("count > 1").limit(1).count():
        raise ValueError("Ambiguous latest order timestamp has different payloads")
    profile["distinct_events"] = events.count()
    profile["exact_duplicate_rows"] = profile["input_rows"] - profile["distinct_events"]
    profile["source_schema"] = history.schema.jsonValue()
    return events, profile


def candidate_order_state(history):
    """Rebuild versioned latest state from all retained raw events, without writes."""
    from pyspark.sql import functions as F, Window
    from retail_monetary_contract import (
        CONTRACT_VERSION, decimal_zero_sql, money_sql, round_money_sql,
    )
    events, profile = validate_candidate_history(history)
    ordered = Window.partitionBy("order_id").orderBy(F.col("event_time").desc(), F.col("event_id").desc())
    current = (events.withColumn("_candidate", F.row_number().over(ordered))
               .where("_candidate = 1").drop("_candidate"))
    current = current.select(*[
        F.expr(money_sql(name)).alias(name) if name in ("order_total", "discount_amount", "tax_amount") else F.col(name)
        for name in ("event_id", *EVENT_PAYLOAD_COLUMNS)
    ])
    current = current.withColumn("recognized_order", F.col("status") != "Cancelled")
    zero = F.expr(decimal_zero_sql())
    current = (current
               .withColumn("recognized_gross_sales", F.when(F.col("recognized_order"), F.col("order_total")).otherwise(zero))
               .withColumn("recognized_discounts", F.when(F.col("recognized_order"), F.col("discount_amount")).otherwise(zero))
               .withColumn("recognized_taxes", F.when(F.col("recognized_order"), F.col("tax_amount")).otherwise(zero))
               .withColumn("pre_refund_revenue", F.when(F.col("recognized_order"), F.expr(
                   round_money_sql("order_total - discount_amount"))).otherwise(zero))
               .withColumn("stream_contract", F.lit(STREAM_CONTRACT_VERSION))
               .withColumn("money_contract", F.lit(CONTRACT_VERSION))
               .withColumn("revenue_basis", F.lit(REVENUE_BASIS)))
    return current, profile


def candidate_minute_metrics(state):
    """Explicit attempts/recognized counts and exact USD pre-refund measures.

    Returned/Processing/Shipped follow the existing batch non-Cancelled rule.
    An actual approved refund cannot be inferred from this event payload. AOV is
    NULL for zero recognized orders; an all-cancelled bucket still reports its
    attempts and cancellation count. Buckets use the latest state's event time.
    """
    from pyspark.sql import functions as F
    from retail_monetary_contract import CONTRACT_VERSION, AGGREGATE_SQL_TYPE, round_money_sql
    recognized = F.col("recognized_order")
    metrics = state.groupBy(F.date_trunc("minute", "event_time").alias("event_minute"), "channel").agg(
        F.count(F.lit(1)).alias("order_attempt_count"),
        F.count(F.when(recognized, 1)).alias("recognized_order_count"),
        F.count(F.when(F.col("status") == "Cancelled", 1)).alias("cancelled_order_count"),
        F.count(F.when(F.col("status") == "Returned", 1)).alias("returned_order_count"),
        F.countDistinct("customer_id").alias("order_attempt_customer_count"),
        F.countDistinct(F.when(recognized, F.col("customer_id"))).alias("recognized_customer_count"),
        F.sum("recognized_gross_sales").cast(AGGREGATE_SQL_TYPE).alias("gross_sales"),
        F.sum("recognized_discounts").cast(AGGREGATE_SQL_TYPE).alias("discounts"),
        F.sum("recognized_taxes").cast(AGGREGATE_SQL_TYPE).alias("taxes"),
        F.sum("pre_refund_revenue").cast(AGGREGATE_SQL_TYPE).alias("pre_refund_revenue"),
    )
    return (metrics.withColumn("avg_pre_refund_order_value", F.expr(round_money_sql(
        "pre_refund_revenue / NULLIF(recognized_order_count, 0)", aggregate=True)))
        .withColumn("stream_contract", F.lit(STREAM_CONTRACT_VERSION))
        .withColumn("money_contract", F.lit(CONTRACT_VERSION))
        .withColumn("revenue_basis", F.lit(REVENUE_BASIS)))


def candidate_frames(history):
    """Shared candidate entry point used by both source adapters."""
    state, profile = candidate_order_state(history)
    return {"order_state": state, "minute_metrics": candidate_minute_metrics(state)}, profile


def incremental_candidate_frames(retained_history, changed_events, previous_state):
    """Reconcile affected orders against retained history, preserving older state.

    This is a migration/parity function, not a replacement streaming checkpoint
    operator. A late revision is ranked against every retained event for its
    order. Moved minute/channel buckets disappear when no latest state remains.
    """
    from pyspark.sql import functions as F
    if not {"event_id", *EVENT_PAYLOAD_COLUMNS} <= set(changed_events.columns):
        raise ValueError("Missing changed-event payload columns")
    # Validate the full retained identity set before accepting an incremental
    # update; this also detects conflicts crossing old/new event boundaries.
    full_state, profile = candidate_order_state(retained_history)
    changed = changed_events.select("event_id", *EVENT_PAYLOAD_COLUMNS).distinct()
    retained = retained_history.select("event_id", *EVENT_PAYLOAD_COLUMNS).distinct()
    if changed.exceptAll(retained).limit(1).count():
        raise ValueError("Changed events are not present in the pinned retained history")
    if previous_state.schema.simpleString() != full_state.schema.simpleString():
        raise ValueError("Previous candidate state schema changed")
    if previous_state.where(~F.coalesce(F.col("stream_contract") == STREAM_CONTRACT_VERSION, F.lit(False))).limit(1).count():
        raise ValueError("Previous state does not use the current candidate contract")
    affected = changed.select("order_id").distinct()
    revised, _ = candidate_order_state(retained_history.join(affected, "order_id", "inner"))
    unchanged = previous_state.join(affected, "order_id", "left_anti")
    # A USING join places its key first; restore the contract column order
    # before EXCEPT ALL, whose comparison is positional in Spark.
    state = unchanged.unionByName(revised).select(*full_state.columns)
    if state.groupBy("order_id").count().where("count > 1").limit(1).count():
        raise ValueError("Duplicate previous candidate order keys")
    if state.exceptAll(full_state).limit(1).count() or full_state.exceptAll(state).limit(1).count():
        raise ValueError("Incremental candidate differs from full retained-history state")
    return {"order_state": state, "minute_metrics": candidate_minute_metrics(state)}, profile
