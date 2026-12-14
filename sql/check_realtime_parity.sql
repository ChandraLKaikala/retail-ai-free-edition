-- Read-only comparison for the existing Retail streams. Bind target_catalog,
-- start_minute and end_minute in a UTC SQL warehouse session. End is exclusive.
-- Use a window of at most one day after both consumers have processed it.
-- This preserves the existing v1 sink contract. A MATCH is not v2 cancellation,
-- exact-money or refund-adjusted batch acceptance. For the versioned historical
-- candidate, use retail_stream_reconciliation.py and docs/RETAIL_REALTIME_PARITY.md.
WITH requested AS (
  SELECT try_cast(:start_minute AS TIMESTAMP) AS first_minute,
         try_cast(:end_minute AS TIMESTAMP) AS last_minute
),
bounds AS (
  SELECT first_minute, last_minute FROM requested
  WHERE current_timezone() IN ('UTC', 'Etc/UTC')
    AND first_minute = date_trunc('MINUTE', first_minute)
    AND last_minute = date_trunc('MINUTE', last_minute)
    AND last_minute > first_minute AND last_minute <= first_minute + INTERVAL 1 DAY
    AND last_minute <= current_timestamp()
),
available_source AS (
  SELECT event_id, order_id, customer_id, store_id, event_time, channel,
         order_total, discount_amount, tax_amount, status, source
  FROM IDENTIFIER(:target_catalog || '.retail_bronze.realtime_order_events')
),
managed_source AS (
  SELECT event_id, order_id, customer_id, store_id, event_time, channel,
         order_total, discount_amount, tax_amount, status, source
  FROM IDENTIFIER(:target_catalog || '.retail_realtime.orders_bronze_stream')
),
cohort AS (
  SELECT order_id FROM available_source CROSS JOIN bounds
  WHERE event_time >= first_minute AND event_time < last_minute
  UNION
  SELECT order_id FROM managed_source CROSS JOIN bounds
  WHERE event_time >= first_minute AND event_time < last_minute
),
-- Compare all retained events for these orders, including corrections outside
-- the requested window. Exact duplicate deliveries have no semantic weight.
available_events AS (
  SELECT DISTINCT e.* FROM available_source e INNER JOIN cohort USING (order_id)
),
managed_events AS (
  SELECT DISTINCT e.* FROM managed_source e INNER JOIN cohort USING (order_id)
),
available_only_events AS (
  SELECT * FROM available_events EXCEPT SELECT * FROM managed_events
),
managed_only_events AS (
  SELECT * FROM managed_events EXCEPT SELECT * FROM available_events
),
conflicting_events AS (
  SELECT 'available' AS consumer, event_id
    FROM available_events GROUP BY event_id HAVING COUNT(*) > 1
  UNION ALL
  SELECT 'managed' AS consumer, event_id
    FROM managed_events GROUP BY event_id HAVING COUNT(*) > 1
),
available_gold AS (
  SELECT event_minute, channel, order_count, unique_customers,
         gross_sales, discounts, revenue, avg_order_value
  FROM IDENTIFIER(:target_catalog || '.retail_gold.live_sales_minute')
  CROSS JOIN bounds WHERE event_minute >= first_minute AND event_minute < last_minute
),
managed_gold AS (
  SELECT event_minute, channel, order_count, unique_customers,
         gross_sales, discounts, revenue, avg_order_value
  FROM IDENTIFIER(:target_catalog || '.retail_realtime.live_sales_minute_pipeline')
  CROSS JOIN bounds WHERE event_minute >= first_minute AND event_minute < last_minute
),
available_only_gold AS (
  SELECT * FROM available_gold EXCEPT SELECT * FROM managed_gold
),
managed_only_gold AS (
  SELECT * FROM managed_gold EXCEPT SELECT * FROM available_gold
),
duplicated_gold AS (
  SELECT 'available' AS consumer, event_minute, channel
    FROM available_gold GROUP BY event_minute, channel HAVING COUNT(*) > 1
  UNION ALL
  SELECT 'managed' AS consumer, event_minute, channel
    FROM managed_gold GROUP BY event_minute, channel HAVING COUNT(*) > 1
),
counts AS (
  SELECT (SELECT COUNT(*) FROM bounds) AS valid_window,
         (SELECT COUNT(*) FROM cohort) AS orders_compared,
         (SELECT COUNT(*) FROM available_only_events) AS available_event_differences,
         (SELECT COUNT(*) FROM managed_only_events) AS managed_event_differences,
         (SELECT COUNT(*) FROM conflicting_events) AS conflicting_event_ids,
         (SELECT COUNT(*) FROM available_gold) AS available_gold_rows,
         (SELECT COUNT(*) FROM managed_gold) AS managed_gold_rows,
         (SELECT COUNT(*) FROM available_only_gold) AS available_gold_differences,
         (SELECT COUNT(*) FROM managed_only_gold) AS managed_gold_differences,
         (SELECT COUNT(*) FROM duplicated_gold) AS duplicate_gold_keys
)
SELECT CASE
  WHEN valid_window = 0 THEN 'INVALID_WINDOW'
  WHEN orders_compared = 0 THEN 'NO_SOURCE_EVIDENCE'
  WHEN available_event_differences + managed_event_differences + conflicting_event_ids > 0
    THEN 'INPUT_MISMATCH'
  WHEN available_gold_differences + managed_gold_differences + duplicate_gold_keys > 0
    THEN 'OUTPUT_MISMATCH'
  WHEN available_gold_rows = 0 OR managed_gold_rows = 0 THEN 'NO_OUTPUT_EVIDENCE'
  ELSE 'MATCH'
END AS comparison_status, counts.*
FROM counts;
