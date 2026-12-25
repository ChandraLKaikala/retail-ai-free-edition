"""Input and publication checks for the daily Retail demand baseline."""

from datetime import date

from retail_candidate_release import table_pin
from retail_publication import read_publication, validate_table_identifier

FORECAST_HISTORY_DAYS = 84
FORECAST_TARGET_DAYS = 30
FORECAST_BACKTEST_DAYS = 21
FORECAST_HOLDOUT_DAYS = 7
FORECAST_EXTRA_INPUTS = ("fact_order_items", "dim_products")



def invalid_forecast_evidence():
    """The same warehouse predicate guards publication and runtime acceptance."""
    measures = ("backtest_mae", "flat_mae", "seasonal_mae", "last_week_mae", "predicted_units", "holdout_units")
    invalid_measure = " OR ".join(f"{name} IS NULL OR isnan({name}) OR {name} < 0 OR {name} = CAST('Infinity' AS DOUBLE)"
                                  for name in measures)
    # With nonnegative units, |sum(predicted - actual)| <= sum(abs(error))
    # <= sum(predicted + actual). Compare in WAPE units with rounding slack.
    relative_bias = f"(holdout_mean_signed_error / nullif(holdout_units, 0) * {FORECAST_HOLDOUT_DAYS})"
    tolerance = "1e-10 * greatest(1D, holdout_wape)"
    return f"""{invalid_measure}
        OR NOT (backtest_mae <=> least(flat_mae, seasonal_mae, last_week_mae))
        OR NOT (forecast_method <=> CASE WHEN flat_mae <= least(seasonal_mae, last_week_mae) THEN '8_week_mean'
             WHEN seasonal_mae <= last_week_mae THEN '8_week_weekday_mean' ELSE 'last_week_repeat' END)
        OR holdout_mean_signed_error IS NULL OR isnan(holdout_mean_signed_error)
        OR abs(holdout_mean_signed_error) = CAST('Infinity' AS DOUBLE)
        OR (holdout_units = 0 AND (holdout_wape IS NOT NULL OR holdout_mean_signed_error < 0))
        OR (holdout_units > 0 AND (holdout_wape IS NULL OR isnan(holdout_wape)
            OR holdout_wape < 0 OR holdout_wape = CAST('Infinity' AS DOUBLE)
            OR {relative_bias} < -1.0000000001
            OR abs({relative_bias}) > holdout_wape + {tolerance}
            OR holdout_wape > 2D + {relative_bias} + {tolerance}))"""


def pinned_forecast_versions(spark, catalog, orders_version, expected_publication, published_input):
    """Bind forecasts to the same committed generation and orders used for scoring."""
    validate_table_identifier(catalog)
    if type(orders_version) is not int or not 0 <= orders_version <= 2**63 - 1:
        raise ValueError("Invalid forecast order snapshot")
    if published_input() != expected_publication:
        raise RuntimeError("Curation publication changed before pinning forecast inputs")

    versions = {"fact_orders": orders_version}
    extra_pins = []
    for table in FORECAST_EXTRA_INPUTS:
        source = f"{catalog}.retail_silver.{table}"
        pin = table_pin(spark, source)
        versions[table] = pin["version"]
        extra_pins.append(pin)
        spark.sql(f"CREATE OR REPLACE TEMP VIEW ml_input_{table} AS SELECT * FROM {source} VERSION AS OF {pin['version']}")
    if any(table_pin(spark, pin["table"])["table_id"] != pin["table_id"] for pin in extra_pins):
        raise RuntimeError("Physical Retail forecast source identity changed during pinning")

    if published_input() != expected_publication:
        raise RuntimeError("Curation publication changed while pinning forecast inputs")
    return versions


def require_forecast_coverage(spark, operations_schema, as_of):
    """Refuse to equate incomplete date coverage with observed zero sales."""
    validate_table_identifier(operations_schema)
    if type(as_of) is not date:
        raise ValueError("Demand coverage requires one explicit business date")
    row = spark.sql(f"""
        SELECT COUNT(DISTINCT business_date) AS observed_days FROM {operations_schema}.ingestion_date_coverage
        WHERE business_date BETWEEN date_sub(:origin, {FORECAST_HISTORY_DAYS - 1}) AND :origin
    """, args={"origin": as_of}).first()
    if row is None or type(row.observed_days) is not int or row.observed_days != FORECAST_HISTORY_DAYS:
        raise RuntimeError("Demand baseline requires uninterrupted certified historical coverage")


def preserve_issue(spark, table):
    """Copy one complete Delta snapshot per origin under the job's single-writer policy."""
    validate_table_identifier(table)
    pin = table_pin(spark, table)
    version = pin["version"]
    support = spark.sql(f"""
        SELECT COUNT(*) AS total, COUNT(DISTINCT product_id) AS products,
               COUNT(DISTINCT forecast_origin) AS origins,
               COUNT_IF(forecast_origin IS NULL OR predicted_units IS NULL OR isnan(predicted_units)
                        OR predicted_units < 0 OR predicted_units = CAST('Infinity' AS DOUBLE)) AS invalid
        FROM {table} VERSION AS OF {version}
    """).first()
    if (support is None or any(type(getattr(support, field, None)) is not int
                              for field in ("total", "products", "origins", "invalid"))
            or support.total <= 0
            or support.total != support.products or support.origins != 1 or support.invalid != 0):
        raise RuntimeError("Cannot archive an incomplete or mixed demand issue")
    if table_pin(spark, table) != pin:
        raise RuntimeError("Published forecast identity or generation changed before archival")
    # Like the active table, the history is a managed Delta table. Never
    # mutate an issued origin or fill it with products from a later revision.
    history = table + "_issues"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {history} LIKE {table}")
    spark.sql(f"""
        INSERT INTO {history} BY NAME
        SELECT issued.* FROM {table} VERSION AS OF {version} AS issued
        WHERE issued.forecast_origin IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM {history} AS prior WHERE prior.forecast_origin = issued.forecast_origin
        )
    """)


def publish_forecast(spark, table, candidate, as_of, versions, expected_publication, published_input):
    """Validate the candidate before replacing the existing managed Delta output."""
    validate_table_identifier(table)
    expected_version, publication_id = expected_publication
    if (type(as_of) is not date or any(type(versions.get(key)) is not int
                or not 0 <= versions[key] <= 2**63 - 1
                for key in ("fact_orders", *FORECAST_EXTRA_INPUTS))):
        raise ValueError("Invalid demand forecast origin or source version")
    params = {
        "as_of": as_of, "orders_version": versions["fact_orders"],
        "order_items_version": versions["fact_order_items"], "products_version": versions["dim_products"],
        "curation_version": expected_version, "publication_id": publication_id,
    }
    candidate_frame = spark.sql(candidate, args=params)
    candidate_frame.createOrReplaceTempView("retail_demand_candidate")
    support = spark.sql(f"""
        WITH source AS (
            SELECT COUNT(*) AS total, COUNT(DISTINCT product_id) AS unique_products FROM ml_input_dim_products
        ), candidate AS (
            SELECT COUNT(*) AS forecasts, COUNT(DISTINCT product_id) AS products,
                   COUNT_IF(NOT (holdout_days <=> {FORECAST_HOLDOUT_DAYS})
                         OR NOT (backtest_days <=> {FORECAST_BACKTEST_DAYS})
                         OR NOT (forecast_days <=> {FORECAST_TARGET_DAYS})
                         OR {invalid_forecast_evidence()}
                         OR NOT (forecast_origin <=> :as_of)
                         OR NOT (forecast_start <=> date_add(:as_of, 1))
                         OR NOT (forecast_end <=> date_add(:as_of, {FORECAST_TARGET_DAYS}))
                         OR NOT (source_start <=> date_sub(:as_of, {FORECAST_HISTORY_DAYS - 1}))
                         OR NOT (forecast_period <=> 'next_30d')
                         OR NOT (curation_version <=> :curation_version)
                         OR NOT (curation_publication_id <=> :publication_id)
                         OR NOT (orders_delta_version <=> :orders_version)
                         OR NOT (order_items_delta_version <=> :order_items_version)
                         OR NOT (products_delta_version <=> :products_version)) AS invalid
            FROM retail_demand_candidate
        ), unexpected AS (
            SELECT COUNT(*) AS unexpected_products
            FROM retail_demand_candidate c LEFT ANTI JOIN ml_input_dim_products p USING(product_id)
        )
        SELECT * FROM source CROSS JOIN candidate CROSS JOIN unexpected
    """, args=params).first()
    if (support is None or any(type(getattr(support, field, None)) is not int for field in
                              ("total", "unique_products", "forecasts", "products", "invalid", "unexpected_products"))
            or support.total <= 0 or support.total != support.unique_products
            or support.total != support.forecasts or support.forecasts != support.products
            or support.invalid != 0 or support.unexpected_products != 0):
        raise RuntimeError("Demand baseline has incomplete or ambiguous observations")
    if published_input() != expected_publication:
        raise RuntimeError("Curation publication changed before publishing demand baseline")
    # Recompute only from the pinned Silver snapshots. The bound daily schedule
    # serializes cooperative curation/publishing; no independent writer lock exists.
    # Preserve an already-served origin before replacing it (including
    # recovery after an interrupted history write). Older pre-lineage
    # installations have no reliable origin and cannot be backfilled.
    if spark.catalog.tableExists(table) and "forecast_origin" in spark.table(table).columns:
        preserve_issue(spark, table)
        if published_input() != expected_publication:
            raise RuntimeError("Curation publication changed during forecast archival")
    candidate_frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    preserve_issue(spark, table)


def verified_forecast_input_versions(spark, catalog):
    """Read one forecast lineage tied to the current committed curation."""
    validate_table_identifier(catalog)
    marker = f"{catalog}.retail_monitoring.curation_publication"
    publication = read_publication(spark, marker)
    if publication is None or publication.status != "PUBLISHED":
        raise RuntimeError("Demand baseline has no committed curation")
    forecast_table = f"{catalog}.retail_ml.demand_forecast"
    forecast_pin = table_pin(spark, forecast_table)
    source_pins = {
        lineage_field: table_pin(spark, f"{catalog}.retail_silver.{source}")
        for lineage_field, source in (
            ("orders_delta_version", "fact_orders"),
            ("order_items_delta_version", "fact_order_items"),
            ("products_delta_version", "dim_products"),
        )
    }
    forecast_version = forecast_pin["version"]
    rows = spark.sql(f"""
        SELECT forecast_origin, curation_version, curation_publication_id, orders_delta_version,
               order_items_delta_version, products_delta_version
        FROM {forecast_table} VERSION AS OF {forecast_version}
        GROUP BY ALL LIMIT 2
    """).collect()
    if len(rows) != 1:
        raise RuntimeError("Demand baseline lineage is empty or ambiguous")
    row = rows[0]
    if (type(row.forecast_origin) is not date or row.curation_version != publication.published_version
            or row.curation_publication_id != publication.publication_id
            or any(type(version) is not int or not 0 <= version <= 2**63 - 1 for version in
                   (row.orders_delta_version, row.order_items_delta_version, row.products_delta_version))):
        raise RuntimeError("Demand baseline lineage does not match committed curation")
    if any(getattr(row, field) > pin["version"] for field, pin in source_pins.items()):
        raise RuntimeError("Demand baseline lineage points past a current source Delta version")
    require_forecast_coverage(spark, f"{catalog}.retail_monitoring", row.forecast_origin)
    if table_pin(spark, forecast_table)["table_id"] != forecast_pin["table_id"]:
        raise RuntimeError("Physical Retail forecast table identity changed during validation")
    if any(table_pin(spark, pin["table"])["table_id"] != pin["table_id"] for pin in source_pins.values()):
        raise RuntimeError("Physical Retail forecast source identity changed during validation")
    if read_publication(spark, marker) != publication:
        raise RuntimeError("Curation publication changed during demand baseline validation")
    return forecast_version, row.products_delta_version
