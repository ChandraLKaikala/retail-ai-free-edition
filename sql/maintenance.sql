-- ============================================================================
-- RetailAI — Delta Lake maintenance (OPTIMIZE + VACUUM)
-- ============================================================================
-- HOW TO RUN — as the final task of the DAB job retail_ai_e2e_job:
--   The bundle runs this maintenance automatically on Sundays in
--   America/Chicago after runtime validation, via notebook RetailAI_EndToEnd_Lakehouse/09_maintenance.py
--   (task key `maintenance` in resources/job.yml). That notebook inspects Delta files and
--   runs eligible OPTIMIZE on 11 tables. VACUUM requires operator confirmation
--   of consumer recovery within 168 hours. Neither this SQL file nor the
--   notebook verifies reader pins or rollback requirements. The notebook uses the
--   bundle's target catalog — no manual step is needed on a job run.
--   The standalone statements below cover ten nonstreaming tables. For live_sales_minute,
--   use the notebook's checkpoint, failure and landing backlog eligibility checks:
--   1. Open a Databricks SQL warehouse (Free Edition: the single
--      2X-Small warehouse) or a serverless SQL session.
--   2. Replace every occurrence of `workspace` below with your target
--      catalog (the bundle default is `workspace`; the notebooks take
--      the catalog from the `catalog` widget / ${var.target_catalog}).
--      There is no SQL variable for the catalog here on purpose: search
--      and replace `workspace.` before running, and double-check the
--      catalog name in the preview before executing.
--   3. Run OPTIMIZE first. Do not run the VACUUM section until each reader's
--      pinned versions, recovery and rollback requirements fit within 168 hours.
--      Run weekly, or after a large ingestion / realtime run — not daily,
--      and not while the DAB job is running (VACUUM must not race a writer).
--
-- WARNING — VACUUM IS NOT UNDOABLE:
--   VACUUM permanently deletes Delta data files that are no longer
--   referenced by the current table version. After VACUUM you cannot
--   time-travel to, or restore, versions older than the retention
--   threshold. RETAIN 168 HOURS (7 days) is deliberate (never RETAIN 0 HOURS in
--   this project): it keeps a week of history for recovery and for
--   any concurrent readers / long-running queries. Do not lower it.
--   If a table is being written to by a concurrent job or stream,
--   wait for that run to finish before running VACUUM on that table.
--
-- Tables covered (Bronze / Silver / Gold / ML):
--   Bronze: retail_bronze.customers, orders, order_items, products
--   Silver: retail_silver.fact_orders, dim_customers
--   Gold:   retail_gold.customer_360, product_kpis, data_quality_kpi
--   ML:     retail_ml.churn_predictions
-- Table names customer_360 / product_kpis were confirmed in
-- 02_silver_gold_pipeline.py, churn_predictions in 04_ml_training.py,
-- and live_sales_minute in 06_realtime_streaming.py.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. OPTIMIZE — compact small files into larger ones for faster reads.
--    Safe to run while tables are being read; run it before VACUUM so
--    VACUUM can clean up the files OPTIMIZE supersedes.
-- ----------------------------------------------------------------------------

OPTIMIZE workspace.retail_bronze.customers;
OPTIMIZE workspace.retail_bronze.orders;
OPTIMIZE workspace.retail_bronze.order_items;
OPTIMIZE workspace.retail_bronze.products;

OPTIMIZE workspace.retail_silver.fact_orders;
OPTIMIZE workspace.retail_silver.dim_customers;

OPTIMIZE workspace.retail_gold.customer_360;
OPTIMIZE workspace.retail_gold.product_kpis;
OPTIMIZE workspace.retail_gold.data_quality_kpi;

OPTIMIZE workspace.retail_ml.churn_predictions;

-- ----------------------------------------------------------------------------
-- 2. VACUUM — permanently remove unreferenced data files older than 7 days.
--    WARNING: not undoable (see header). RETAIN 168 HOURS (7 days), not 0.
--    Run only after OPTIMIZE, and only when no job/stream is writing
--    to the table at the same time.
-- ----------------------------------------------------------------------------

VACUUM workspace.retail_bronze.customers RETAIN 168 HOURS;
VACUUM workspace.retail_bronze.orders RETAIN 168 HOURS;
VACUUM workspace.retail_bronze.order_items RETAIN 168 HOURS;
VACUUM workspace.retail_bronze.products RETAIN 168 HOURS;

VACUUM workspace.retail_silver.fact_orders RETAIN 168 HOURS;
VACUUM workspace.retail_silver.dim_customers RETAIN 168 HOURS;

VACUUM workspace.retail_gold.customer_360 RETAIN 168 HOURS;
VACUUM workspace.retail_gold.product_kpis RETAIN 168 HOURS;
-- NOTE: retail_gold.data_quality_kpi is listed in the project brief;
-- confirm the exact table name in the workspace (e.g. in 03_data_quality_checks.py
-- output) before running VACUUM on it — VACUUM on a wrong name fails
-- harmlessly, but do not guess a replacement name.
VACUUM workspace.retail_gold.data_quality_kpi RETAIN 168 HOURS;

VACUUM workspace.retail_ml.churn_predictions RETAIN 168 HOURS;
