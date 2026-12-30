-- ============================================================================
-- PHASE 2 Verification: Reconciliation, Quarantine Breakdown & SCD Type 2
-- Replace meridian_t07 with your meridian_tNN catalog.
-- ============================================================================

USE CATALOG meridian_t07;

-- 1. Reconciliation Proof: Bronze rows == Silver rows + Quarantine rows (variance = 0)
-- Take screenshot -> evidence/p2_bronze_silver_reconciliation.png
WITH counts AS (
  SELECT
    'web_sales' AS entity,
    (SELECT COUNT(*) FROM bronze.web_sales)         AS bronze_rows,
    (SELECT COUNT(*) FROM silver.web_sales)         AS silver_rows,
    (SELECT COUNT(*) FROM ops.quarantine_web_sales) AS quarantine_rows
  UNION ALL
  SELECT
    'web_returns' AS entity,
    (SELECT COUNT(*) FROM bronze.web_returns),
    (SELECT COUNT(*) FROM silver.web_returns),
    (SELECT COUNT(*) FROM ops.quarantine_web_returns)
)
SELECT
  entity,
  bronze_rows,
  silver_rows,
  quarantine_rows,
  (silver_rows + quarantine_rows)                AS accounted_rows,
  bronze_rows - (silver_rows + quarantine_rows)  AS variance
FROM counts;

-- 2. Inspect Quarantine Reason Breakdown (including SHIP_DATE_BEFORE_SOLD_DATE outliers)
SELECT
  concat_ws(', ', quarantine_reasons) AS violation_type,
  COUNT(*)                            AS quarantined_row_count
FROM ops.quarantine_web_sales
GROUP BY 1
ORDER BY quarantined_row_count DESC;

SELECT
  concat_ws(', ', quarantine_reasons) AS violation_type,
  COUNT(*)                            AS quarantined_row_count
FROM ops.quarantine_web_returns
GROUP BY 1
ORDER BY quarantined_row_count DESC;

-- 3. Prove 1-row-per-business-key uniqueness across Silver facts and static dimensions
SELECT 'silver.web_sales'    AS table_name, COUNT(*) - COUNT(DISTINCT CONCAT(order_number, '-', item_sk)) AS duplicate_keys FROM silver.web_sales
UNION ALL SELECT 'silver.web_returns', COUNT(*) - COUNT(DISTINCT CONCAT(order_number, '-', item_sk)) FROM silver.web_returns
UNION ALL SELECT 'silver.dim_item',     COUNT(*) - COUNT(DISTINCT item_sk)     FROM silver.dim_item
UNION ALL SELECT 'silver.dim_web_site', COUNT(*) - COUNT(DISTINCT web_site_sk) FROM silver.dim_web_site
UNION ALL SELECT 'silver.dim_web_page', COUNT(*) - COUNT(DISTINCT web_page_sk) FROM silver.dim_web_page
UNION ALL SELECT 'silver.dim_date',     COUNT(*) - COUNT(DISTINCT date_sk)     FROM silver.dim_date;

-- 4. Prove Customer SCD Type 2 History (>2 versions across batches with __START_AT / __END_AT)
-- Take screenshot -> evidence/p2_customer_scd2_versions.png
SELECT
  customer_sk,
  customer_id,
  preferred_customer_flag,
  is_preferred_customer,
  customer_email,
  __START_AT,
  __END_AT,
  _batch_id
FROM silver.dim_customer
WHERE customer_sk IN (1, 2, 3, 4, 5)
ORDER BY customer_sk, __START_AT;

-- Summary count of customers with 3+ SCD Type 2 versions
SELECT
  version_count,
  COUNT(*) AS customers_in_bucket
FROM (
  SELECT customer_sk, COUNT(*) AS version_count
  FROM silver.dim_customer
  GROUP BY customer_sk
)
GROUP BY version_count
ORDER BY version_count DESC;