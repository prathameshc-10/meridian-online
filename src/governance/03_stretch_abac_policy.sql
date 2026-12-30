-- ============================================================================
-- PHASE 4 (Step 10 Stretch Goal): Tag-Driven ABAC Column Mask Policies
-- ============================================================================

CREATE OR REPLACE POLICY abac_mask_direct_pii_email
ON SCHEMA meridian_t05.gold
COMMENT 'ABAC tag-driven email mask applied automatically to any column tagged personal_data_type = direct_pii_email'
COLUMN MASK meridian_t05.gov.fn_mask_customer_email
TO `account users`
EXCEPT `t05_pii_readers`
FOR TABLES
MATCH COLUMNS has_tag_value('personal_data_type', 'direct_pii_email') AS email_col
ON COLUMN email_col;

CREATE OR REPLACE POLICY abac_mask_direct_pii_name
ON SCHEMA meridian_t05.gold
COMMENT 'ABAC tag-driven name mask applied automatically to any column tagged personal_data_type = direct_pii_name'
COLUMN MASK meridian_t05.gov.fn_mask_customer_name
TO `account users`
EXCEPT `t05_pii_readers`
FOR TABLES
MATCH COLUMNS has_tag_value('personal_data_type', 'direct_pii_name') AS name_col
ON COLUMN name_col;

CREATE OR REPLACE POLICY abac_mask_financial_profit
ON SCHEMA meridian_t05.gold
COMMENT 'ABAC tag-driven financial mask applied automatically to any column tagged personal_data_type = financial_profit'
COLUMN MASK meridian_t05.gov.fn_mask_net_profit
TO `account users`
EXCEPT `t05_pii_readers`
FOR TABLES
MATCH COLUMNS has_tag_value('personal_data_type', 'financial_profit') AS profit_col
ON COLUMN profit_col;