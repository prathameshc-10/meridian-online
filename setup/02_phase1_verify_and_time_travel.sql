-- ============================================================================
-- PHASE 1 (Steps 7 & 8): Incremental Batch Proof, Lineage & Delta Time Travel
-- Replace meridian_t07 with your meridian_tNN catalog.
-- ============================================================================

USE CATALOG meridian_t07;

-- 1. Inspect raw batch files landed in the Managed Volume
SELECT path, size, modification_time
FROM list_files('/Volumes/meridian_t07/landing/raw_files/')
WHERE path LIKE '%.parquet'
ORDER BY path;

-- 2. Verify incremental batch row counts and lineage metadata in Bronze
SELECT
  _batch_id,
  _source_file,
  MIN(_ingested_at) AS batch_ingested_at,
  COUNT(*)          AS rows_ingested
FROM bronze.web_sales
GROUP BY _batch_id, _source_file
ORDER BY _batch_id;

SELECT
  _batch_id,
  COUNT(*) AS customer_records_in_batch
FROM bronze.customer
GROUP BY _batch_id
ORDER BY _batch_id;

-- 3. Inspect Delta Lake transaction history across the 3 pipeline updates
-- Take screenshot -> evidence/p1_delta_history.png
DESCRIBE HISTORY bronze.web_sales;

-- 4. Time-travel query: compare earlier table version (after Batch 1) vs current state (after Batch 3)
-- Note: Check DESCRIBE HISTORY output above to pick the exact version number for Update 1 (typically version 1 or 2)
-- Take screenshot -> evidence/p1_delta_time_travel.png
SELECT 'version_1_snapshot' AS snapshot, COUNT(*) AS total_rows, COUNT(DISTINCT _batch_id) AS batches_present
FROM bronze.web_sales VERSION AS OF 1
UNION ALL
SELECT 'current_version',                COUNT(*),               COUNT(DISTINCT _batch_id)
FROM bronze.web_sales;