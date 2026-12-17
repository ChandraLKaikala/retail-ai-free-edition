-- Read-only Bronze diagnostic. Bind the reviewed target_catalog identifier.
-- Silver keeps a nullable on-time flag for existing consumers.
WITH parsed AS (
  SELECT TRY_CAST(ship_date AS DATE) AS shipped,
         TRY_CAST(estimated_delivery AS DATE) AS expected,
         TRY_CAST(actual_delivery AS DATE) AS delivered,
         actual_delivery IS NULL AS awaiting_delivery,
         estimated_delivery IS NULL AS missing_estimate
  FROM IDENTIFIER(:target_catalog || '.retail_bronze.shipments')
),
classified AS (
  SELECT CASE
    WHEN shipped IS NULL OR shipped > current_date()
      OR (NOT missing_estimate AND (expected IS NULL OR expected < shipped))
      OR (NOT awaiting_delivery AND (delivered IS NULL OR delivered < shipped OR delivered > current_date()))
      THEN 'INVALID'
    WHEN awaiting_delivery OR missing_estimate THEN 'UNKNOWN'
    WHEN delivered <= expected THEN 'ON_TIME'
    ELSE 'LATE' END AS delivery_evidence
  FROM parsed
)
SELECT delivery_evidence, COUNT(*) AS shipments
FROM classified GROUP BY delivery_evidence ORDER BY delivery_evidence
