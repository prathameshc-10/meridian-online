-- ============================================================================
-- PHASE 4 (Steps 2, 4, 5, 6, 9): Tags, Entitlements, RLS, CLS & Least-Privilege Grants
-- Catalog: meridian_t05 | Idempotent (safe for repeated Phase 5 job execution)
-- ============================================================================

USE CATALOG meridian_t05;

-- ----------------------------------------------------------------------------
-- A. Apply Governed Tags to All 6 Schemas (Step 2)
-- ----------------------------------------------------------------------------
ALTER SCHEMA meridian_t05.landing SET TAGS ('medallion_layer' = 'landing',    'sensitivity_level' = 'restricted');
ALTER SCHEMA meridian_t05.bronze  SET TAGS ('medallion_layer' = 'bronze',     'sensitivity_level' = 'restricted');
ALTER SCHEMA meridian_t05.silver  SET TAGS ('medallion_layer' = 'silver',     'sensitivity_level' = 'confidential');
ALTER SCHEMA meridian_t05.gold    SET TAGS ('medallion_layer' = 'gold',       'sensitivity_level' = 'internal');
ALTER SCHEMA meridian_t05.gov     SET TAGS ('medallion_layer' = 'governance', 'sensitivity_level' = 'restricted');
ALTER SCHEMA meridian_t05.ops     SET TAGS ('medallion_layer' = 'operations', 'sensitivity_level' = 'internal');

-- ----------------------------------------------------------------------------
-- B. Multi-Site Entitlement Mapping Table in gov Schema (Step 4)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS meridian_t05.gov.site_entitlements (
  principal_email STRING COMMENT 'Databricks user email or group name entitled to the web site',
  web_site_id STRING COMMENT 'Entitled business web_site_id from gold.dim_web_site',
  site_name STRING COMMENT 'Friendly site_name for administrative readability',
  is_active BOOLEAN COMMENT 'True when entitlement is currently active',
  entitlement_role STRING COMMENT 'Business justification for multi-site access',
  granted_at TIMESTAMP COMMENT 'Timestamp when entitlement row was recorded',
  CONSTRAINT pk_site_entitlements PRIMARY KEY (principal_email, web_site_id)
)
COMMENT 'Row-level security entitlement table supporting multiple web_site_id grants per user.';

-- Seed 2 populated web sites for current_user() to prove multi-site per-user filtering
MERGE INTO meridian_t05.gov.site_entitlements AS target
USING (
  SELECT
    current_user() AS principal_email,
    web_site_id,
    site_name,
    'Regional Online Manager (multi-site entitlement: 2 sites)' AS entitlement_role
  FROM (
    SELECT DISTINCT s.web_site_id, s.site_name
    FROM meridian_t05.gold.dim_web_site s
    JOIN meridian_t05.gold.fct_web_sales f
      ON s.web_site_id = f.web_site_id
    ORDER BY s.site_name, s.web_site_id
    LIMIT 2
  )
) AS src
ON target.principal_email = src.principal_email
   AND target.web_site_id = src.web_site_id
WHEN NOT MATCHED THEN
  INSERT (principal_email, web_site_id, site_name, is_active, entitlement_role, granted_at)
  VALUES (src.principal_email, src.web_site_id, src.site_name, TRUE, src.entitlement_role, current_timestamp());

-- ----------------------------------------------------------------------------
-- C. Row Filter & Column Mask SQL UDFs in gov Schema (Steps 4 & 5)
-- ----------------------------------------------------------------------------

-- 1. Multi-site Row Filter UDF (admins see all rows; others see mapped active sites)
CREATE OR REPLACE FUNCTION meridian_t05.gov.fn_filter_web_site(p_web_site_id STRING)
RETURNS BOOLEAN
COMMENT 'Row filter UDF: members of t05_admins see all sites; others see only active web_site_id rows assigned in gov.site_entitlements.'
RETURN
  is_account_group_member('t05_admins')
  OR EXISTS (
    SELECT 1
    FROM meridian_t05.gov.site_entitlements e
    WHERE e.principal_email = current_user()
      AND e.web_site_id = p_web_site_id
      AND e.is_active = TRUE
  );

-- 2. Partial Masking UDF for Customer Email (e.g. c***@meridian-online.example)
CREATE OR REPLACE FUNCTION meridian_t05.gov.fn_mask_customer_email(p_email STRING)
RETURNS STRING
COMMENT 'Partial PII mask: returns full email for t05_pii_readers; otherwise preserves first character and domain.'
RETURN
  CASE
    WHEN is_account_group_member('t05_pii_readers') THEN p_email
    WHEN p_email IS NULL THEN NULL
    WHEN instr(p_email, '@') > 1 THEN concat(left(p_email, 1), '***@', split_part(p_email, '@', 2))
    ELSE '***@redacted.invalid'
  END;

-- 3. Initials Redaction UDF for Customer Full Name (e.g. J. [REDACTED])
CREATE OR REPLACE FUNCTION meridian_t05.gov.fn_mask_customer_name(p_name STRING)
RETURNS STRING
COMMENT 'Direct PII mask: returns full customer name for t05_pii_readers; otherwise redacts to first initial.'
RETURN
  CASE
    WHEN is_account_group_member('t05_pii_readers') THEN p_name
    WHEN p_name IS NULL OR length(trim(p_name)) = 0 THEN '[REDACTED]'
    ELSE concat(upper(left(trim(p_name), 1)), '. [REDACTED]')
  END;

-- 4. Full Financial Redaction (NULL) UDF for Net Profit (ws_net_profit)
CREATE OR REPLACE FUNCTION meridian_t05.gov.fn_mask_net_profit(p_profit DECIMAL(12,2))
RETURNS DECIMAL(12,2)
COMMENT 'Financial profit mask: returns net_profit for t05_pii_readers; returns NULL for unauthorized users.'
RETURN
  CASE
    WHEN is_account_group_member('t05_pii_readers') THEN p_profit
    ELSE CAST(NULL AS DECIMAL(12,2))
  END;

-- ----------------------------------------------------------------------------
-- D. Tag Every Sensitive Gold Column & Attach Masks + Row Filters (Steps 2 & 6)
--    Note: Pipeline-managed Gold tables are Materialized Views, requiring
--    ALTER MATERIALIZED VIEW rather than ALTER TABLE.
-- ----------------------------------------------------------------------------

-- Tag sensitive columns
ALTER MATERIALIZED VIEW meridian_t05.gold.dim_customer
  ALTER COLUMN customer_email
  SET TAGS ('sensitivity_level' = 'restricted', 'personal_data_type' = 'direct_pii_email');

ALTER MATERIALIZED VIEW meridian_t05.gold.dim_customer
  ALTER COLUMN customer_full_name
  SET TAGS ('sensitivity_level' = 'restricted', 'personal_data_type' = 'direct_pii_name');

ALTER MATERIALIZED VIEW meridian_t05.gold.fct_web_sales
  ALTER COLUMN net_profit
  SET TAGS ('sensitivity_level' = 'confidential', 'personal_data_type' = 'financial_profit');

-- Attach column masks
ALTER MATERIALIZED VIEW meridian_t05.gold.dim_customer
  ALTER COLUMN customer_email
  SET MASK meridian_t05.gov.fn_mask_customer_email;

ALTER MATERIALIZED VIEW meridian_t05.gold.dim_customer
  ALTER COLUMN customer_full_name
  SET MASK meridian_t05.gov.fn_mask_customer_name;

ALTER MATERIALIZED VIEW meridian_t05.gold.fct_web_sales
  ALTER COLUMN net_profit
  SET MASK meridian_t05.gov.fn_mask_net_profit;

-- Attach multi-site row filter to Gold facts and web_site dimension
ALTER MATERIALIZED VIEW meridian_t05.gold.dim_web_site
  SET ROW FILTER meridian_t05.gov.fn_filter_web_site ON (web_site_id);

ALTER MATERIALIZED VIEW meridian_t05.gold.fct_web_sales
  SET ROW FILTER meridian_t05.gov.fn_filter_web_site ON (web_site_id);

ALTER MATERIALIZED VIEW meridian_t05.gold.fct_web_returns
  SET ROW FILTER meridian_t05.gov.fn_filter_web_site ON (web_site_id);

-- ----------------------------------------------------------------------------
-- E. Least-Privilege Access: Grant Consumers Access to Gold ONLY (Step 9)
-- ----------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG meridian_t05 TO `account users`;
GRANT USE SCHEMA  ON SCHEMA meridian_t05.gold TO `account users`;
GRANT SELECT      ON SCHEMA meridian_t05.gold TO `account users`;