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
