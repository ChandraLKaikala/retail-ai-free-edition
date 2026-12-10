-- RetailAI: read-only maintenance inventory. Supply target_catalog as a
-- Databricks SQL named parameter (the existing adopted catalog is workspace).
-- The session catalog changes; no persistent object is written.
-- Run guarded 09_maintenance.py for checkpoint-aware maintenance.
-- Do not execute cleanup until all reader and rollback requirements are verified.
USE CATALOG IDENTIFIER(:target_catalog);

DESCRIBE DETAIL retail_bronze.customers;
DESCRIBE DETAIL retail_bronze.orders;
DESCRIBE DETAIL retail_bronze.order_items;
DESCRIBE DETAIL retail_bronze.products;
DESCRIBE DETAIL retail_silver.fact_orders;
DESCRIBE DETAIL retail_silver.dim_customers;
DESCRIBE DETAIL retail_gold.customer_360;
DESCRIBE DETAIL retail_gold.product_kpis;
DESCRIBE DETAIL retail_gold.data_quality_kpi;
DESCRIBE DETAIL retail_ml.churn_predictions;
