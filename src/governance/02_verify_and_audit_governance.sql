-- ============================================================================
-- PHASE 4 (Steps 7, 8, 9): Governance Audit & Group-Toggle Verification Suite
-- ============================================================================

USE CATALOG meridian_t05;

-- 1. Compliance Audit Query (Step 9):
--    Prove EVERY column tagged as sensitive (confidential or restricted) has an active column mask
--    Take screenshot -> evidence/p4_governed_tags_and_mask_audit.png
SELECT
  ct.catalog_name,
  ct.schema_name,
  ct.table_name,
  ct.column_name,
  ct.tag_name,
  ct.tag_value                                   AS sensitivity_classification,
  pdt.tag_value                                  AS personal_data_type,
  cm.mask_name                                   AS attached_mask_udf,
  CASE
    WHEN cm.mask_name IS NOT NULL THEN 'COMPLIANT_MASKED'
    ELSE 'VIOLATION_UNMASKED'
  END                                            AS audit_status
FROM meridian_t05.information_schema.column_tags ct
LEFT JOIN meridian_t05.information_schema.column_tags pdt
  ON ct.catalog_name = pdt.catalog_name
 AND ct.schema_name  = pdt.schema_name
 AND ct.table_name   = pdt.table_name
 AND ct.column_name  = pdt.column_name
 AND pdt.tag_name    = 'personal_data_type'
LEFT JOIN meridian_t05.information_schema.column_masks cm
  ON ct.table_name   = cm.table_name
 AND ct.column_name  = cm.column_name
WHERE ct.tag_name = 'sensitivity_level'
  AND ct.tag_value IN ('confidential', 'restricted')
ORDER BY ct.table_name, ct.column_name;

-- Verify schema-level governed tags across all 6 schemas
SELECT catalog_name, schema_name, tag_name, tag_value
FROM meridian_t05.information_schema.schema_tags
ORDER BY schema_name, tag_name;

-- Inspect your multi-site entitlements in gov.site_entitlements
SELECT * FROM meridian_t05.gov.site_entitlements;

-- 2. Repeatable Access Test Suite (Step 8):
--    Re-run Queries 2A, 2B, and 2C across the 3 group-membership states below!

-- 2A. Confirm active session identity & current group memberships
SELECT
  current_user()                              AS active_user,
  is_account_group_member('t05_admins')       AS is_admin_all_rows,
  is_account_group_member('t05_pii_readers')  AS is_pii_reader_unmasked;

-- 2B. Test Row Filter + Financial Profit Mask across Gold Fact & Metric View
SELECT
  web_site_id,
  site_name,
  ROUND(MEASURE(net_sales), 2)          AS net_sales,
  ROUND(MEASURE(return_rate_value)*100, 2) AS return_rate_pct,
  ROUND(MEASURE(net_profit), 2)         AS governed_net_profit
FROM meridian_t05.gold.mv_online_performance
GROUP BY ALL
ORDER BY web_site_id;

-- 2C. Test Customer Email (Partial Mask) & Customer Name (Initials Redaction) + Fact Profit Mask
SELECT
  c.customer_id,
  c.customer_full_name,
  c.customer_email,
  c.preferred_customer_flag,
  f.web_site_id,
  f.gross_sales_amount,
  f.net_profit
FROM meridian_t05.gold.fct_web_sales f
JOIN meridian_t05.gold.dim_customer c
  ON f.customer_version_sk = c.customer_version_sk
ORDER BY f.order_number, f.item_sk
LIMIT 10;

-- 3. Silent-Filtering Check (Step 7):
--    Verify Gold Visual Data Prep (built from unfiltered Silver) retains full 257 rows
SELECT
  COUNT(*) AS vdp_total_rows,
  ROUND(SUM(gross_sales_amount), 2) AS vdp_unfiltered_total_gross_sales
FROM meridian_t05.gold.vdp_category_monthly_returns;