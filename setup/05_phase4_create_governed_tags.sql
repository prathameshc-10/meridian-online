-- ============================================================================
-- PHASE 4 (Step 1): Create Account-Level Governed Tag Policies
-- ============================================================================

CREATE GOVERNED TAG sensitivity_level
DESCRIPTION 'Data sensitivity classification tier for Meridian Online lakehouse assets'
VALUES ('public', 'internal', 'confidential', 'restricted');

CREATE GOVERNED TAG personal_data_type
DESCRIPTION 'Classification of personal identifiable information (PII) or sensitive financial fields'
VALUES ('none', 'direct_pii_email', 'direct_pii_name', 'financial_profit');

CREATE GOVERNED TAG medallion_layer
DESCRIPTION 'Medallion architecture zone or operational schema role'
VALUES ('landing', 'bronze', 'silver', 'gold', 'governance', 'operations');