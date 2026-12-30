-- ============================================================================
-- PHASE 3 Verification: Declared Grains, Point-in-Time SCD2 & Metric Reconciliation
-- ============================================================================

USE CATALOG meridian_t05;

-- 1. Verify Gold row counts, zero duplicate grain keys, and 100% point-in-time customer_version_sk resolution
SELECT
  'gold.fct_web_sales' AS table_name,
  COUNT(*) AS total_rows,
  COUNT(*) - COUNT(DISTINCT sales_line_key) AS duplicate_grain_keys,
  SUM(CASE WHEN customer_version_sk IS NULL THEN 1 ELSE 0 END) AS unmatched_pit_customers,
  SUM(CASE WHEN web_site_sk IS NULL THEN 1 ELSE 0 END) AS missing_rls_site_keys
FROM gold.fct_web_sales
UNION ALL
SELECT
  'gold.fct_web_returns',
  COUNT(*),
  COUNT(*) - COUNT(DISTINCT return_line_key),
  SUM(CASE WHEN customer_version_sk IS NULL THEN 1 ELSE 0 END),
  SUM(CASE WHEN web_site_sk IS NULL THEN 1 ELSE 0 END)
FROM gold.fct_web_returns;

-- 2. Prove Point-in-Time SCD Type 2 Join: Repeat Cohort A customers (customer_sk <= 150)
--    bind to DIFFERENT historical customer_version_sk & loyalty flags across 1998, 1999, and 2000 orders!
WITH customer_versions AS (
  SELECT
    customer_sk,
    COUNT(DISTINCT customer_version_sk) AS distinct_versions
  FROM gold.fct_web_sales
  WHERE customer_sk <= 150
  GROUP BY customer_sk
  HAVING COUNT(DISTINCT customer_version_sk) >= 2
)
SELECT
  f.customer_sk,
  c.customer_id,
  YEAR(f.sold_date) AS order_year,
  f.sold_date,
  f.customer_version_sk,
  cv.distinct_versions,
  c.preferred_customer_flag AS loyalty_tier_at_order_time,
  c.valid_from_date,
  c.valid_to_date,
  c.is_current_version
FROM gold.fct_web_sales f
JOIN customer_versions cv
  ON f.customer_sk = cv.customer_sk
JOIN gold.dim_customer c
  ON f.customer_version_sk = c.customer_version_sk
WHERE f.customer_sk <= 150
ORDER BY f.customer_sk, f.sold_date
LIMIT 25;

-- 3. Verify table grain comments & key column comments exist in Unity Catalog information_schema
SELECT table_name, comment AS declared_table_grain_comment
FROM meridian_t05.information_schema.tables
WHERE table_schema = 'gold'
ORDER BY table_name;

-- 4. Metric View Reconciliation Proof (Step 6):
--    Compare MEASURE(...) from gold.mv_online_performance against an independent query on Gold facts
--    Take screenshot -> evidence/p3_metric_reconciliation.png
WITH mv_by_site AS (
  SELECT
    site_name,
    ROUND(MEASURE(net_sales), 2)                 AS mv_net_sales,
    ROUND(MEASURE(return_rate_value) * 100, 4)   AS mv_return_rate_val_pct,
    ROUND(MEASURE(return_rate_units) * 100, 4)   AS mv_return_rate_unit_pct,
    ROUND(MEASURE(average_order_value), 2)       AS mv_aov,
    ROUND(MEASURE(avg_ship_delay_days), 4)       AS mv_ship_delay,
    ROUND(MEASURE(page_type_conversion_rate) * 100, 4) AS mv_page_conv_pct,
    ROUND(MEASURE(net_profit), 2)                AS mv_net_profit
  FROM gold.mv_online_performance
  GROUP BY ALL
),
direct_fact_by_site AS (
  SELECT
    s.site_name,
    ROUND(SUM(f.gross_sales_amount) - COALESCE(SUM(r.return_amount), 0), 2) AS fact_net_sales,
    ROUND((COALESCE(SUM(r.return_amount), 0) / NULLIF(SUM(f.gross_sales_amount), 0)) * 100, 4) AS fact_return_rate_val_pct,
    ROUND((CAST(COALESCE(SUM(r.return_quantity), 0) AS DOUBLE) / NULLIF(CAST(SUM(f.quantity) AS DOUBLE), 0)) * 100, 4) AS fact_return_rate_unit_pct,
    ROUND(SUM(f.gross_sales_amount) / NULLIF(COUNT(DISTINCT f.order_number), 0), 2) AS fact_aov,
    ROUND(CAST(SUM(f.ship_delay_days) AS DOUBLE) / NULLIF(CAST(COUNT(1) AS DOUBLE), 0), 4) AS fact_ship_delay,
    ROUND((CAST(COUNT(DISTINCT CASE WHEN f.is_conversion_page_type THEN f.order_number END) AS DOUBLE) / NULLIF(CAST(COUNT(DISTINCT f.order_number) AS DOUBLE), 0)) * 100, 4) AS fact_page_conv_pct,
    ROUND(SUM(f.net_profit) - COALESCE(SUM(r.return_net_loss), 0), 2) AS fact_net_profit
  FROM gold.fct_web_sales f
  LEFT JOIN gold.fct_web_returns r
    ON f.order_number = r.order_number
   AND f.item_sk      = r.item_sk
  LEFT JOIN gold.dim_web_site s
    ON f.web_site_sk  = s.web_site_sk
  GROUP BY s.site_name
)
SELECT
  m.site_name,
  m.mv_net_sales,
  d.fact_net_sales,
  (m.mv_net_sales - d.fact_net_sales) AS net_sales_diff,
  m.mv_return_rate_val_pct,
  d.fact_return_rate_val_pct,
  (m.mv_return_rate_val_pct - d.fact_return_rate_val_pct) AS return_rate_diff,
  m.mv_aov,
  d.fact_aov,
  (m.mv_aov - d.fact_aov) AS aov_diff,
  m.mv_net_profit,
  d.fact_net_profit,
  (m.mv_net_profit - d.fact_net_profit) AS profit_diff
FROM mv_by_site m
JOIN direct_fact_by_site d
  ON m.site_name = d.site_name
ORDER BY m.site_name;