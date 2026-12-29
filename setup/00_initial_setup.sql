-- ============================================================================
-- PHASE 0 (Section 5): Initial Catalog, Schemas, and Managed Volume Setup
-- Replace t07 with your assigned two-digit trainee ID (tNN) everywhere.
-- ============================================================================

-- 1. Confirm identity and available sample schemas
SELECT current_user() AS me, current_version() AS dbsql_version;
SHOW SCHEMAS IN samples;

-- 2. Create project catalog
-- NOTE: If CREATE CATALOG fails on your workspace, switch to: USE CATALOG workspace;
-- and prefix schemas below with t07_ (e.g., CREATE SCHEMA IF NOT EXISTS t07_landing ...)
CREATE CATALOG IF NOT EXISTS meridian_t05
  COMMENT 'Project Meridian capstone, Package 05 (Meridian Online), trainee 07';

USE CATALOG meridian_t05;

-- 3. Create one schema per Medallion layer, plus governance and operations
CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw file drops';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Append-only raw tables';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Validated, conformed tables';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Business-ready models and metric views';
CREATE SCHEMA IF NOT EXISTS gov     COMMENT 'Security functions and entitlement tables';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Data quality results and monitoring';

-- 4. Create Managed Volume for incoming batch files
CREATE VOLUME IF NOT EXISTS landing.raw_files
  COMMENT 'Landing zone for batch file drops';

-- 5. Verify creation (Take screenshot -> evidence/p0_catalog_setup.png)
SHOW SCHEMAS IN meridian_t05;
SHOW VOLUMES IN meridian_t05.landing;