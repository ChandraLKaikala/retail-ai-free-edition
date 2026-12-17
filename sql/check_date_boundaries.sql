-- Read-only Databricks SQL fixture. No catalog, clock or customer records required.
-- Run in a UTC session. Any mismatch raises an error.
WITH examples(raw, expected) AS (
  VALUES (CAST(NULL AS STRING), CAST(NULL AS DATE)), ('bad', NULL),
         ('2025-02-29', NULL), ('2024-02-30', NULL),
         ('2024-02-29', DATE '2024-02-29'), ('2024-03-01', DATE '2024-03-01')
),
inventory AS (
  SELECT COUNT_IF(NOT (TRY_CAST(raw AS DATE) <=> expected)) AS incorrect,
         COUNT_IF(TRY_CAST(raw AS DATE) IS NULL) AS undated,
         COUNT_IF(raw IS NOT NULL AND TRY_CAST(raw AS DATE) IS NULL) AS malformed
  FROM examples
),
instants(raw, expected) AS (
  VALUES ('2024-03-01T00:30:00+01:00', DATE '2024-02-29'),
         ('2024-02-29T23:59:59.999999Z', DATE '2024-02-29'),
         ('2024-03-01T00:00:00Z', DATE '2024-03-01'),
         ('2024-02-29T23:30:00-01:00', DATE '2024-03-01')
),
boundaries AS (
  SELECT COUNT_IF(NOT (CAST(TRY_CAST(raw AS TIMESTAMP) AS DATE) <=> expected)) AS incorrect_utc
  FROM instants
)
SELECT CASE WHEN current_timezone() IN ('UTC','Etc/UTC') AND incorrect=0
                 AND undated=4 AND malformed=3 AND incorrect_utc=0 THEN 'PASS'
            ELSE raise_error('Invalid date conversion, undated count or UTC boundary') END AS result,
       undated, malformed, incorrect_utc
FROM inventory CROSS JOIN boundaries
