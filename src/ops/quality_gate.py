# Databricks notebook source
# MAGIC %md
# MAGIC # Meridian Online — Post-Load Data Quality Gate (`05_data_quality_gate`)
# MAGIC Evaluates Gold star-schema integrity, Bronze-Silver-Quarantine reconciliation, governance mask coverage,
# MAGIC and quarantine SLA thresholds. Persists all check results to `<catalog>.ops.dq_run_results` before failing on violations.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

dbutils.widgets.text("catalog", "meridian_t05", "1. Target Catalog")
dbutils.widgets.text("job_run_id", "manual_run", "2. Lakeflow Job Run ID")
dbutils.widgets.text("batch_number", "auto", "3. Batch Parameter")
dbutils.widgets.text("max_quarantine_rate_pct", "5.0", "4. Max Allowed Quarantine Rate (%)")

catalog = dbutils.widgets.get("catalog").strip()
job_run_id = dbutils.widgets.get("job_run_id").strip()
batch_param = dbutils.widgets.get("batch_number").strip()
max_quarantine_rate_pct = float(dbutils.widgets.get("max_quarantine_rate_pct").strip())

evaluated_at = datetime.now(timezone.utc)

# Ensure ops.dq_run_results audit table exists
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_run_results (
    job_run_id STRING COMMENT 'Lakeflow job run identifier',
    batch_parameter STRING COMMENT 'Batch number parameter passed to the job run',
    evaluated_at TIMESTAMP COMMENT 'UTC timestamp when quality gate ran',
    check_name STRING COMMENT 'Unique quality gate rule identifier',
    target_object STRING COMMENT 'Primary table or layer validated',
    observed_value DOUBLE COMMENT 'Measured numeric value for the check',
    expected_threshold STRING COMMENT 'Expected condition or SLA threshold',
    status STRING COMMENT 'PASSED or FAILED',
    details STRING COMMENT 'Diagnostic context for operators'
  )
  COMMENT 'Operational data quality gate history written by meridian_t05_job.'
""")

# Pre-flight warning if runner is not in tNN_admins (RLS would hide non-entitled Gold rows)
trainee_suffix = catalog.split("_t")[-1] if "_t" in catalog else "05"
admin_group = f"t{trainee_suffix}_admins"
is_admin = spark.sql(f"SELECT is_account_group_member('{admin_group}') AS ok").first()["ok"]
if not is_admin:
  raise PermissionError(
      f"Active runner is not currently in '{admin_group}'. Add yourself back to '{admin_group}' "
      "before running operational quality checks so row filters do not mask Gold counts."
  )

# COMMAND ----------

results = []


def record_check(check_name: str, target_obj: str, observed: float, threshold_desc: str, passed: bool, details: str):
  status = "PASSED" if passed else "FAILED"
  print(f"[{status:<6}] {check_name:<36} | observed={observed:<10.4f} | expected={threshold_desc} | {details}")
  results.append(
      Row(
          job_run_id=job_run_id,
          batch_parameter=batch_param,
          evaluated_at=evaluated_at,
          check_name=check_name,
          target_object=target_obj,
          observed_value=float(observed),
          expected_threshold=threshold_desc,
          status=status,
          details=details,
      )
  )


# Check 1: Non-empty Gold facts & Visual Data Prep output
sales_cnt = spark.table(f"{catalog}.gold.fct_web_sales").count()
returns_cnt = spark.table(f"{catalog}.gold.fct_web_returns").count()
vdp_cnt = spark.table(f"{catalog}.gold.vdp_category_monthly_returns").count()
min_gold_cnt = min(sales_cnt, returns_cnt, vdp_cnt)
record_check(
    check_name="gold_tables_non_empty",
    target_obj=f"{catalog}.gold.*",
    observed=float(min_gold_cnt),
    threshold_desc="> 0 rows across fct_web_sales, fct_web_returns, vdp_category_monthly_returns",
    passed=(min_gold_cnt > 0),
    details=f"fct_web_sales={sales_cnt}, fct_web_returns={returns_cnt}, vdp={vdp_cnt}",
)

# Check 2: Zero duplicate grain keys in Gold facts
dup_sales = spark.sql(f"""
  SELECT COUNT(*) - COUNT(DISTINCT sales_line_key) AS d FROM {catalog}.gold.fct_web_sales
""").first()["d"]
dup_returns = spark.sql(f"""
  SELECT COUNT(*) - COUNT(DISTINCT return_line_key) AS d FROM {catalog}.gold.fct_web_returns
""").first()["d"]
total_dups = int(dup_sales) + int(dup_returns)
record_check(
    check_name="no_duplicate_gold_grain_keys",
    target_obj=f"{catalog}.gold.fct_web_sales & fct_web_returns",
    observed=float(total_dups),
    threshold_desc="== 0 duplicate grain keys",
    passed=(total_dups == 0),
    details=f"sales_dups={dup_sales}, return_dups={dup_returns}",
)

# Check 3: Zero orphan fact rows (referential integrity to point-in-time dim_customer, dim_item, dim_web_site, dim_date)
orphan_sales = spark.sql(f"""
  SELECT COUNT(*) AS c
  FROM {catalog}.gold.fct_web_sales f
  LEFT JOIN {catalog}.gold.dim_customer c ON f.customer_version_sk = c.customer_version_sk
  LEFT JOIN {catalog}.gold.dim_item i     ON f.item_sk = i.item_sk
  LEFT JOIN {catalog}.gold.dim_web_site s ON f.web_site_sk = s.web_site_sk
  LEFT JOIN {catalog}.gold.dim_date d     ON f.sold_date_sk = d.date_sk
  WHERE c.customer_version_sk IS NULL
     OR i.item_sk IS NULL
     OR s.web_site_sk IS NULL
     OR d.date_sk IS NULL
""").first()["c"]
record_check(
    check_name="no_orphan_fact_foreign_keys",
    target_obj=f"{catalog}.gold.fct_web_sales",
    observed=float(orphan_sales),
    threshold_desc="== 0 orphan fact rows",
    passed=(int(orphan_sales) == 0),
    details=f"unmatched dimension FK rows={orphan_sales}",
)

# Check 4: Bronze == Silver + Quarantine row reconciliation
bronze_sales = spark.table(f"{catalog}.bronze.web_sales").count()
silver_sales = spark.table(f"{catalog}.silver.web_sales").count()
quar_sales = spark.table(f"{catalog}.ops.quarantine_web_sales").count()
recon_variance = abs(int(bronze_sales) - (int(silver_sales) + int(quar_sales)))
record_check(
    check_name="bronze_silver_quarantine_reconciles",
    target_obj=f"{catalog}.silver.web_sales",
    observed=float(recon_variance),
    threshold_desc="== 0 row variance (Bronze - (Silver + Quarantine))",
    passed=(recon_variance == 0),
    details=f"bronze={bronze_sales}, silver={silver_sales}, quarantine={quar_sales}",
)

# Check 5: Every sensitive-tagged column has an active column mask
unmasked_sensitive = spark.sql(f"""
  SELECT COUNT(*) AS c
  FROM {catalog}.information_schema.column_tags ct
  LEFT JOIN {catalog}.information_schema.column_masks cm
    ON ct.table_name = cm.table_name AND ct.column_name = cm.column_name
  WHERE ct.tag_name = 'sensitivity_level'
    AND ct.tag_value IN ('confidential', 'restricted')
    AND cm.mask_name IS NULL
""").first()["c"]
record_check(
    check_name="all_sensitive_columns_masked",
    target_obj=f"{catalog}.information_schema.column_masks",
    observed=float(unmasked_sensitive),
    threshold_desc="== 0 unmasked sensitive columns",
    passed=(int(unmasked_sensitive) == 0),
    details=f"unmasked restricted/confidential columns={unmasked_sensitive}",
)

# Check 6: Quarantine rate within operational SLA threshold (configurable via max_quarantine_rate_pct)
quar_rate_pct = (quar_sales / bronze_sales * 100.0) if bronze_sales > 0 else 0.0
record_check(
    check_name="quarantine_rate_within_sla",
    target_obj=f"{catalog}.ops.quarantine_web_sales",
    observed=round(quar_rate_pct, 4),
    threshold_desc=f"<= {max_quarantine_rate_pct:.2f}%",
    passed=(quar_rate_pct <= max_quarantine_rate_pct),
    details=f"quarantine_rate={quar_rate_pct:.2f}% vs SLA max={max_quarantine_rate_pct:.2f}%",
)

# COMMAND ----------

# Persist every check outcome BEFORE raising failure so failed runs remain auditable in ops.dq_run_results
schema = StructType([
    StructField("job_run_id", StringType(), False),
    StructField("batch_parameter", StringType(), False),
    StructField("evaluated_at", TimestampType(), False),
    StructField("check_name", StringType(), False),
    StructField("target_object", StringType(), False),
    StructField("observed_value", DoubleType(), False),
    StructField("expected_threshold", StringType(), False),
    StructField("status", StringType(), False),
    StructField("details", StringType(), False),
])

results_df = spark.createDataFrame(results, schema=schema)
results_df.write.mode("append").saveAsTable(f"{catalog}.ops.dq_run_results")

failed_checks = [r.check_name for r in results if r.status == "FAILED"]
if failed_checks:
  raise RuntimeError(
      f"Data Quality Gate FAILED on {len(failed_checks)} check(s): {', '.join(failed_checks)}. "
      f"Inspect {catalog}.ops.dq_run_results for run_id={job_run_id}."
  )

print(f"\nAll {len(results)} data quality checks PASSED and were logged to {catalog}.ops.dq_run_results.")