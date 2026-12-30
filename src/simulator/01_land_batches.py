# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Meridian Online — Parameterized Landing Simulator (`01_land_batches.py`)
# MAGIC Simulates incremental batch file arrivals into `/Volumes/<catalog>/<landing_schema>/raw_files/<entity>/batch_<NNN>/`.

# COMMAND ----------

import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# 1. Declare job/notebook parameters via widgets
dbutils.widgets.text("catalog", "meridian_t05", "1. Target Catalog")
dbutils.widgets.text(
    "schema_prefix", "", "2. Schema Prefix (e.g. t05_ if workspace)"
)
dbutils.widgets.text("batch_number", "1", "3. Batch Number (1..5 or auto)")
dbutils.widgets.text("rows_per_batch", "3000", "4. Max Fact Rows per Batch")
dbutils.widgets.dropdown(
    "allow_overwrite", "false", ["false", "true"], "5. Overwrite Existing Batch"
)

catalog = dbutils.widgets.get("catalog").strip()
schema_prefix = dbutils.widgets.get("schema_prefix").strip()
batch_raw = dbutils.widgets.get("batch_number").strip().lower()
rows_per_batch = int(dbutils.widgets.get("rows_per_batch").strip())
allow_overwrite = dbutils.widgets.get("allow_overwrite").strip().lower() == "true"

landing_schema = f"{schema_prefix}landing"
volume_root = f"/Volumes/{catalog}/{landing_schema}/raw_files"

if not os.path.exists(volume_root):
  raise FileNotFoundError(
      f"Volume root {volume_root} does not exist. Run"
      " setup/00_initial_setup.sql first."
  )


# Resolve 'auto' batch number by inspecting existing web_sales batch folders
def resolve_batch_number(raw_val: str, base_path: str) -> int:
  if raw_val != "auto":
    return int(raw_val)
  sales_dir = os.path.join(base_path, "web_sales")
  if not os.path.exists(sales_dir):
    return 1
  existing = [
      int(name.split("_")[1])
      for name in os.listdir(sales_dir)
      if name.startswith("batch_") and name.split("_")[1].isdigit()
  ]
  return (max(existing) + 1) if existing else 1


batch_num = resolve_batch_number(batch_raw, volume_root)
batch_tag = f"batch_{batch_num:03d}"

# Map batches 1..5 to disjoint TPC-DS calendar years (1998..2002)
YEAR_BY_BATCH = {1: 1998, 2: 1999, 3: 2000, 4: 2001, 5: 2002}
target_year = YEAR_BY_BATCH.get(batch_num, 2002)
CUSTOMER_COHORT_MAX_SK = 5000

print(
    f"Landing {batch_tag} (target sold year = {target_year}, max rows ="
    f" {rows_per_batch}) into {volume_root}"
)

# COMMAND ----------


def write_batch_parquet(df: DataFrame, entity: str) -> int:
  """Writes a single-file Parquet drop for an entity/batch and returns landed row count."""
  target_dir = os.path.join(volume_root, entity, batch_tag)
  if os.path.exists(target_dir) and os.listdir(target_dir) and not allow_overwrite:
    print(
        f"[SKIP] {target_dir} already exists and allow_overwrite=false."
        " Skipping write."
    )
    return spark.read.parquet(target_dir).count()

  os.makedirs(os.path.dirname(target_dir), exist_ok=True)
  df.coalesce(1).write.mode("overwrite").parquet(target_dir)
  cnt = spark.read.parquet(target_dir).count()
  print(f"[OK]   {entity:<13} | {batch_tag} | {cnt:>6} rows -> {target_dir}")
  return cnt


# COMMAND ----------

# 2. Land static conformed dimensions ONCE in Batch 1
summary_counts = {}

if batch_num == 1:
  dim_web_site = spark.table("samples.tpcds_sf1.web_site")
  dim_web_page = spark.table("samples.tpcds_sf1.web_page")
  dim_item = spark.table("samples.tpcds_sf1.item")
  dim_date = spark.table("samples.tpcds_sf1.date_dim").filter(
      F.col("d_year").between(1990, 2006)
  )

  summary_counts["web_site"] = write_batch_parquet(dim_web_site, "web_site")
  summary_counts["web_page"] = write_batch_parquet(dim_web_page, "web_page")
  summary_counts["item"] = write_batch_parquet(dim_item, "item")
  summary_counts["date_dim"] = write_batch_parquet(dim_date, "date_dim")
else:
  print(
      f"[INFO] Static dimensions (web_site, web_page, item, date_dim) skipped"
      f" for {batch_tag}."
  )

# COMMAND ----------

# 3. Land Customer dimension: Base load in Batch 1, SCD Type 2 delta changes in Batches 2+
#    Cohort A (c_customer_sk <= 150) mutates in EVERY batch > 1, producing 3+ versions by Batch 3.
base_customers = spark.table("samples.tpcds_sf1.customer").filter(
    F.col("c_customer_sk") <= CUSTOMER_COHORT_MAX_SK
)

if batch_num == 1:
  summary_counts["customer"] = write_batch_parquet(base_customers, "customer")
else:
  # Select Cohort A (1..150, mutates every wave) + a batch-specific sliding cohort (50 customers)
  wave_start = 150 + (batch_num - 2) * 50 + 1
  wave_end = wave_start + 49

  cdc_customers = (
      base_customers.filter(
          (F.col("c_customer_sk") <= 150)
          | F.col("c_customer_sk").between(wave_start, wave_end)
      )
      .withColumn(
          "c_preferred_cust_flag",
          F.when(
              ((F.col("c_customer_sk") + F.lit(batch_num)) % 2) == 0, F.lit("Y")
          ).otherwise(F.lit("N")),
      )
      .withColumn(
          "c_email_address",
          F.concat(
              F.lower(F.coalesce(F.col("c_first_name"), F.lit("cust"))),
              F.lit("."),
              F.col("c_customer_sk").cast("string"),
              F.lit(f".v{batch_num}@meridian-online.example"),
          ),
      )
  )
  summary_counts["customer"] = write_batch_parquet(cdc_customers, "customer")

# COMMAND ----------

# 4. Slice disjoint web_sales batch by sold year + consistent customer cohort, then inject bad data
date_sks_for_year = (
    spark.table("samples.tpcds_sf1.date_dim")
    .filter(F.col("d_year") == target_year)
    .select("d_date_sk")
)

clean_sales = (
    spark.table("samples.tpcds_sf1.web_sales")
    .join(
        date_sks_for_year,
        F.col("ws_sold_date_sk") == F.col("d_date_sk"),
        "inner",
    )
    .drop("d_date_sk")
    .filter(
        F.col("ws_bill_customer_sk").isNotNull()
        & (F.col("ws_bill_customer_sk") <= CUSTOMER_COHORT_MAX_SK)
        & F.col("ws_order_number").isNotNull()
        & F.col("ws_item_sk").isNotNull()
        & F.col("ws_web_site_sk").isNotNull()
        & (F.col("ws_ship_date_sk") >= F.col("ws_sold_date_sk"))
        & (F.col("ws_net_paid") >= 0)
        & (F.col("ws_sales_price") >= 0)
        & (F.col("ws_quantity") > 0)
    )
    .dropDuplicates(["ws_order_number", "ws_item_sk"])
    .orderBy("ws_sold_date_sk", "ws_order_number", "ws_item_sk")
    .limit(rows_per_batch)
    .cache()
)

order_type = clean_sales.schema["ws_order_number"].dataType
item_type = clean_sales.schema["ws_item_sk"].dataType
ship_type = clean_sales.schema["ws_ship_date_sk"].dataType
paid_type = clean_sales.schema["ws_net_paid"].dataType
price_type = clean_sales.schema["ws_sales_price"].dataType
offset_base = batch_num * 10_000_000

# Bad-data slice A: 15 rows with NULL business key (ws_order_number = NULL)
bad_sales_null_key = clean_sales.limit(15).withColumn(
    "ws_order_number", F.lit(None).cast(order_type)
)

# Bad-data slice B: 15 rows with invalid negative amounts (distinct synthetic order key)
bad_sales_neg_amt = (
    clean_sales.limit(30)
    .subtract(clean_sales.limit(15))
    .withColumn(
        "ws_order_number",
        (F.col("ws_order_number") + F.lit(offset_base + 1_000_000)).cast(
            order_type
        ),
    )
    .withColumn("ws_net_paid", F.lit(-99.99).cast(paid_type))
    .withColumn("ws_sales_price", F.lit(-99.99).cast(price_type))
)

# Bad-data slice C: 20 rows with ship-delay outlier (ws_ship_date_sk < ws_sold_date_sk)
bad_sales_ship_outlier = (
    clean_sales.limit(50)
    .subtract(clean_sales.limit(30))
    .withColumn(
        "ws_order_number",
        (F.col("ws_order_number") + F.lit(offset_base + 2_000_000)).cast(
            order_type
        ),
    )
    .withColumn(
        "ws_ship_date_sk",
        (F.col("ws_sold_date_sk") - F.lit(10)).cast(ship_type),
    )
)

# Bad-data slice D: 20 exact duplicate rows
bad_sales_duplicates = clean_sales.limit(70).subtract(clean_sales.limit(50))

batch_sales_with_noise = (
    clean_sales.unionByName(bad_sales_null_key)
    .unionByName(bad_sales_neg_amt)
    .unionByName(bad_sales_ship_outlier)
    .unionByName(bad_sales_duplicates)
)

summary_counts["web_sales"] = write_batch_parquet(
    batch_sales_with_noise, "web_sales"
)

# COMMAND ----------

# 5. Extract matching web_returns for this batch's clean web_sales orders + inject bad data
clean_sales_keys = clean_sales.select(
    F.col("ws_order_number").alias("_join_order"),
    F.col("ws_item_sk").alias("_join_item"),
)

clean_returns = (
    spark.table("samples.tpcds_sf1.web_returns")
    .join(
        clean_sales_keys,
        (F.col("wr_order_number") == F.col("_join_order"))
        & (F.col("wr_item_sk") == F.col("_join_item")),
        "inner",
    )
    .drop("_join_order", "_join_item")
    .filter(
        F.col("wr_returned_date_sk").isNotNull()
        & (F.col("wr_return_amt") >= 0)
        & (F.col("wr_return_quantity") > 0)
    )
    .dropDuplicates(["wr_order_number", "wr_item_sk"])
    .orderBy("wr_returned_date_sk", "wr_order_number", "wr_item_sk")
    .cache()
)

ret_order_type = clean_returns.schema["wr_order_number"].dataType
ret_amt_type = clean_returns.schema["wr_return_amt"].dataType

bad_ret_null_key = clean_returns.limit(5).withColumn(
    "wr_order_number", F.lit(None).cast(ret_order_type)
)

bad_ret_neg_amt = (
    clean_returns.limit(10)
    .subtract(clean_returns.limit(5))
    .withColumn(
        "wr_order_number",
        (F.col("wr_order_number") + F.lit(offset_base + 3_000_000)).cast(
            ret_order_type
        ),
    )
    .withColumn("wr_return_amt", F.lit(-45.50).cast(ret_amt_type))
)

bad_ret_duplicates = clean_returns.limit(15).subtract(clean_returns.limit(10))

batch_returns_with_noise = (
    clean_returns.unionByName(bad_ret_null_key)
    .unionByName(bad_ret_neg_amt)
    .unionByName(bad_ret_duplicates)
)

summary_counts["web_returns"] = write_batch_parquet(
    batch_returns_with_noise, "web_returns"
)

clean_sales.unpersist()
clean_returns.unpersist()

print("\n=== Batch Landing Summary ===")
for k, v in summary_counts.items():
  print(f"  {k:<13}: {v} rows")

# COMMAND ----------


