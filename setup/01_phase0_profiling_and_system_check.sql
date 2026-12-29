-- ============================================================================
-- PHASE 0 (Steps 3 & 6): Source Table Profiling & System Tables Readability
-- Dataset: samples.tpcds_sf1 (Package 05: Meridian Online)
-- ============================================================================

-- 1. Confirm exact column names and types for all 7 assigned tables
DESCRIBE TABLE samples.tpcds_sf1.web_sales;
DESCRIBE TABLE samples.tpcds_sf1.web_returns;
DESCRIBE TABLE samples.tpcds_sf1.web_site;
DESCRIBE TABLE samples.tpcds_sf1.web_page;
DESCRIBE TABLE samples.tpcds_sf1.item;
DESCRIBE TABLE samples.tpcds_sf1.customer;
DESCRIBE TABLE samples.tpcds_sf1.date_dim;

-- 2. Row counts across all 7 assigned tables
SELECT 'web_sales'   AS table_name, 'fact'      AS role, COUNT(*) AS row_count FROM samples.tpcds_sf1.web_sales
UNION ALL SELECT 'web_returns',     'fact',              COUNT(*) FROM samples.tpcds_sf1.web_returns
UNION ALL SELECT 'customer',        'dimension',         COUNT(*) FROM samples.tpcds_sf1.customer
UNION ALL SELECT 'item',            'dimension',         COUNT(*) FROM samples.tpcds_sf1.item
UNION ALL SELECT 'web_site',        'dimension',         COUNT(*) FROM samples.tpcds_sf1.web_site
UNION ALL SELECT 'web_page',        'dimension',         COUNT(*) FROM samples.tpcds_sf1.web_page
UNION ALL SELECT 'date_dim',        'dimension',         COUNT(*) FROM samples.tpcds_sf1.date_dim
ORDER BY role DESC, row_count DESC;

-- 3. Fact date ranges, grain uniqueness, null rates, and baseline ship delays
SELECT
  MIN(d_sold.d_date)                                             AS min_sold_date,
  MAX(d_sold.d_date)                                             AS max_sold_date,
  COUNT(*)                                                       AS total_sales_rows,
  COUNT(DISTINCT CONCAT(ws.ws_order_number, '-', ws.ws_item_sk)) AS distinct_order_item_keys,
  COUNT(DISTINCT ws.ws_order_number)                             AS distinct_orders,
  SUM(CASE WHEN ws.ws_bill_customer_sk IS NULL THEN 1 ELSE 0 END) AS null_customer_sk,
  SUM(CASE WHEN ws.ws_web_site_sk IS NULL THEN 1 ELSE 0 END)      AS null_web_site_sk,
  SUM(CASE WHEN ws.ws_net_profit IS NULL THEN 1 ELSE 0 END)       AS null_net_profit,
  SUM(CASE WHEN ws.ws_ship_date_sk < ws.ws_sold_date_sk THEN 1 ELSE 0 END) AS natural_negative_ship_delays
FROM samples.tpcds_sf1.web_sales ws
LEFT JOIN samples.tpcds_sf1.date_dim d_sold
  ON ws.ws_sold_date_sk = d_sold.d_date_sk;

-- 4. Verify web_returns grain and join match rate to web_sales on (order_number, item_sk)
SELECT
  MIN(d_ret.d_date)                                              AS min_return_date,
  MAX(d_ret.d_date)                                              AS max_return_date,
  COUNT(*)                                                       AS total_return_rows,
  COUNT(DISTINCT CONCAT(wr.wr_order_number, '-', wr.wr_item_sk)) AS distinct_return_order_item_keys,
  SUM(CASE WHEN ws.ws_order_number IS NOT NULL THEN 1 ELSE 0 END) AS matched_to_web_sales
FROM samples.tpcds_sf1.web_returns wr
LEFT JOIN samples.tpcds_sf1.date_dim d_ret
  ON wr.wr_returned_date_sk = d_ret.d_date_sk
LEFT JOIN samples.tpcds_sf1.web_sales ws
  ON wr.wr_order_number = ws.ws_order_number
 AND wr.wr_item_sk      = ws.ws_item_sk;

-- 5. Profile row-filter dimension (web_site), page types (web_page), and sensitive customer PII
SELECT web_site_sk, web_site_id, web_name, web_company_name
FROM samples.tpcds_sf1.web_site
ORDER BY web_site_sk;

SELECT wp_type, COUNT(*) AS page_count
FROM samples.tpcds_sf1.web_page
GROUP BY wp_type
ORDER BY page_count DESC;

SELECT
  COUNT(*) AS total_customers,
  COUNT(DISTINCT c_customer_sk) AS distinct_customer_sk,
  SUM(CASE WHEN c_email_address IS NULL THEN 1 ELSE 0 END) AS null_emails,
  SUM(CASE WHEN c_first_name IS NULL AND c_last_name IS NULL THEN 1 ELSE 0 END) AS null_names,
  SUM(CASE WHEN c_preferred_cust_flag = 'Y' THEN 1 ELSE 0 END) AS preferred_customers
FROM samples.tpcds_sf1.customer;

-- 6. Check which system schemas and tables are visible/readable (Phase 7 dependency)
-- Take screenshot -> evidence/p0_system_tables.png
SHOW SCHEMAS IN system;

SELECT table_schema, table_name, table_type
FROM system.information_schema.tables
WHERE table_schema IN ('billing', 'lakeflow', 'query', 'access', 'compute', 'storage')
ORDER BY table_schema, table_name;