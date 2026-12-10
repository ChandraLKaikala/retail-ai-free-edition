-- RetailAI: read-only maintenance inventory for the ten nonstreaming tables.
-- Replace workspace with the existing target catalog and check it before execution.
-- This file deliberately performs no OPTIMIZE or VACUUM.
-- Use 09_maintenance.py in inspect mode to see all eleven tables and the
-- AvailableNow checkpoint eligibility evidence. After coordinating writers
-- and verifying reader/rollback retention, use that notebook's execute mode.
-- Its verified_consumer_retention widget defaults to false.
-- Keep the seven-day (168 hour) minimum; never delete old files merely to
-- satisfy a quota. Streaming Gold needs the existing checkpoint safeguards.

DESCRIBE DETAIL workspace.retail_bronze.customers;
DESCRIBE DETAIL workspace.retail_bronze.orders;
DESCRIBE DETAIL workspace.retail_bronze.order_items;
DESCRIBE DETAIL workspace.retail_bronze.products;
DESCRIBE DETAIL workspace.retail_silver.fact_orders;
DESCRIBE DETAIL workspace.retail_silver.dim_customers;
DESCRIBE DETAIL workspace.retail_gold.customer_360;
DESCRIBE DETAIL workspace.retail_gold.product_kpis;
DESCRIBE DETAIL workspace.retail_gold.data_quality_kpi;
DESCRIBE DETAIL workspace.retail_ml.churn_predictions;

-- Reference only; the notebook performs the operator-gated maintenance:
-- VACUUM workspace.retail_bronze.customers RETAIN 168 HOURS;
-- VACUUM workspace.retail_bronze.orders RETAIN 168 HOURS;
-- VACUUM workspace.retail_bronze.order_items RETAIN 168 HOURS;
-- VACUUM workspace.retail_bronze.products RETAIN 168 HOURS;
-- VACUUM workspace.retail_silver.fact_orders RETAIN 168 HOURS;
-- VACUUM workspace.retail_silver.dim_customers RETAIN 168 HOURS;
-- VACUUM workspace.retail_gold.customer_360 RETAIN 168 HOURS;
-- VACUUM workspace.retail_gold.product_kpis RETAIN 168 HOURS;
-- VACUUM workspace.retail_gold.data_quality_kpi RETAIN 168 HOURS;
-- VACUUM workspace.retail_ml.churn_predictions RETAIN 168 HOURS;
