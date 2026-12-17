"""Input and publication checks for the daily Retail demand baseline."""

from datetime import date

from retail_publication import read_publication, validate_table_identifier

FORECAST_HISTORY_DAYS = 84
FORECAST_TARGET_DAYS = 30
FORECAST_BACKTEST_DAYS = 21
FORECAST_HOLDOUT_DAYS = 7
FORECAST_EXTRA_INPUTS = ("fact_order_items", "dim_products")


def pinned_forecast_versions(spark, catalog, orders_version, expected_publication, published_input):
    """Bind forecasts to the same committed generation and orders used for scoring."""
    validate_table_identifier(catalog)
    if type(orders_version) is not int or orders_version < 0:
        raise ValueError("Invalid forecast order snapshot")
    if published_input() != expected_publication:
        raise RuntimeError("Curation publication changed before pinning forecast inputs")

    versions = {"fact_orders": orders_version}
    for table in FORECAST_EXTRA_INPUTS:
        source = f"{catalog}.retail_silver.{table}"
        version = getattr(spark.sql(f"DESCRIBE HISTORY {source} LIMIT 1").first(), "version", None)
        if type(version) is not int or version < 0:
            raise RuntimeError("Missing or invalid forecast source snapshot")
        versions[table] = version
        spark.sql(f"CREATE OR REPLACE TEMP VIEW ml_input_{table} AS SELECT * FROM {source} VERSION AS OF {version}")

    if published_input() != expected_publication:
        raise RuntimeError("Curation publication changed while pinning forecast inputs")
    return versions


def require_forecast_coverage(spark, operations_schema, as_of):
    """Refuse to equate incomplete date coverage with observed zero sales."""
    validate_table_identifier(operations_schema)
    row = spark.sql(f"""
        SELECT COUNT(DISTINCT business_date) AS observed_days FROM {operations_schema}.ingestion_date_coverage
        WHERE business_date BETWEEN date_sub(:origin, {FORECAST_HISTORY_DAYS - 1}) AND :origin
    """, args={"origin": as_of}).first()
    if row is None or row.observed_days != FORECAST_HISTORY_DAYS:
        raise RuntimeError("Demand baseline requires uninterrupted certified historical coverage")


def preserve_issue(spark, table):
    """Copy one complete Delta snapshot per origin under the job's single-writer policy."""
    validate_table_identifier(table)
    version = getattr(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first(), "version", None)
    if type(version) is not int or version < 0:
        raise RuntimeError("Invalid published demand snapshot")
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
                         OR predicted_units IS NULL OR predicted_units < 0) AS invalid
            FROM retail_demand_candidate
        )
        SELECT * FROM source CROSS JOIN candidate
    """).first()
    if (support is None or not support.total or support.total != support.unique_products
            or support.total != support.forecasts or support.forecasts != support.products or support.invalid != 0):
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


def verified_forecast_product_version(spark, catalog):
    """Read one forecast lineage tied to the current committed curation."""
    validate_table_identifier(catalog)
    marker = f"{catalog}.retail_monitoring.curation_publication"
    publication = read_publication(spark, marker)
    if publication is None or publication.status != "PUBLISHED":
        raise RuntimeError("Demand baseline has no committed curation")
    rows = spark.sql(f"""
        SELECT forecast_origin, curation_version, curation_publication_id, orders_delta_version,
               order_items_delta_version, products_delta_version
        FROM {catalog}.retail_ml.demand_forecast
        GROUP BY ALL LIMIT 2
    """).collect()
    if len(rows) != 1:
        raise RuntimeError("Demand baseline lineage is empty or ambiguous")
    row = rows[0]
    if (type(row.forecast_origin) is not date or row.curation_version != publication.published_version
            or row.curation_publication_id != publication.publication_id
            or any(type(version) is not int or version < 0 for version in
                   (row.orders_delta_version, row.order_items_delta_version, row.products_delta_version))):
        raise RuntimeError("Demand baseline lineage does not match committed curation")
    require_forecast_coverage(spark, f"{catalog}.retail_monitoring", row.forecast_origin)
    if read_publication(spark, marker) != publication:
        raise RuntimeError("Curation publication changed during demand baseline validation")
    return row.products_delta_version
