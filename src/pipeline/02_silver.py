# Silver Layer & Quarantine: Conformed Types, Expectations, Quarantine & Customer SCD Type 2
# Pipeline: meridian_tNN_pipeline (runs alongside src/pipeline/01_bronze.py)

try:
  from pyspark import pipelines as dp
except ImportError:
  import dlt as dp

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("meridian.catalog", "meridian_t07").strip()
SCHEMA_PREFIX = spark.conf.get("meridian.schema_prefix", "").strip()

BRONZE_SCHEMA = f"{SCHEMA_PREFIX}bronze"
SILVER_SCHEMA = f"{SCHEMA_PREFIX}silver"
OPS_SCHEMA = f"{SCHEMA_PREFIX}ops"


def deduplicate_latest(df: DataFrame, key_cols: list[str]) -> DataFrame:
  """Keeps one latest record per business/surrogate key for static dimensions."""
  w = Window.partitionBy(*[F.col(c) for c in key_cols]).orderBy(
      F.col("_batch_id").desc_nulls_last(),
      F.col("_ingested_at").desc_nulls_last(),
      F.col("_source_file").desc_nulls_last(),
  )
  return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


# ==============================================================================
# 1. Static Conformed Dimensions (Typed, Business-Friendly Names, Deduplicated)
# ==============================================================================


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.dim_date",
    comment="Conformed calendar date dimension (grain: 1 row per calendar date / date_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_date_key", "date_sk IS NOT NULL AND calendar_date IS NOT NULL")
def silver_dim_date():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.date_dim")
  dedup = deduplicate_latest(raw, ["d_date_sk"])
  return dedup.select(
      F.col("d_date_sk").cast("bigint").alias("date_sk"),
      F.trim(F.col("d_date_id")).cast("string").alias("date_id"),
      F.col("d_date").cast("date").alias("calendar_date"),
      F.col("d_year").cast("int").alias("calendar_year"),
      F.col("d_qoy").cast("int").alias("calendar_quarter"),
      F.col("d_moy").cast("int").alias("calendar_month"),
      F.date_format(F.col("d_date").cast("date"), "yyyy-MM").cast("string").alias("year_month"),
      F.col("d_dom").cast("int").alias("day_of_month"),
      F.trim(F.col("d_day_name")).cast("string").alias("day_name"),
      F.trim(F.col("d_quarter_name")).cast("string").alias("quarter_name"),
      (F.upper(F.trim(F.col("d_weekend"))) == F.lit("Y")).cast("boolean").alias("is_weekend"),
      F.col("_batch_id").cast("int"),
      F.col("_ingested_at").cast("timestamp"),
      F.col("_source_file").cast("string"),
  )


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.dim_web_site",
    comment="Conformed e-commerce web site dimension used for multi-site row-level security (grain: 1 row per web_site_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_web_site_key", "web_site_sk IS NOT NULL AND web_site_id IS NOT NULL")
def silver_dim_web_site():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.web_site")
  dedup = deduplicate_latest(raw, ["web_site_sk"])
  return dedup.select(
      F.col("web_site_sk").cast("bigint").alias("web_site_sk"),
      F.trim(F.col("web_site_id")).cast("string").alias("web_site_id"),
      F.trim(F.col("web_name")).cast("string").alias("site_name"),
      F.trim(F.col("web_class")).cast("string").alias("site_class"),
      F.trim(F.col("web_manager")).cast("string").alias("site_manager"),
      F.trim(F.col("web_mkt_class")).cast("string").alias("market_class"),
      F.trim(F.col("web_market_manager")).cast("string").alias("market_manager"),
      F.trim(F.col("web_company_name")).cast("string").alias("company_name"),
      F.trim(F.col("web_country")).cast("string").alias("country"),
      F.col("web_tax_percentage").cast("decimal(5,2)").alias("tax_percentage"),
      F.col("web_rec_start_date").cast("date").alias("record_start_date"),
      F.col("web_rec_end_date").cast("date").alias("record_end_date"),
      F.col("_batch_id").cast("int"),
      F.col("_ingested_at").cast("timestamp"),
      F.col("_source_file").cast("string"),
  )


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.dim_web_page",
    comment="Conformed web page dimension supplying page_type for conversion metrics (grain: 1 row per web_page_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_web_page_key", "web_page_sk IS NOT NULL")
def silver_dim_web_page():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.web_page")
  dedup = deduplicate_latest(raw, ["wp_web_page_sk"])
  return dedup.select(
      F.col("wp_web_page_sk").cast("bigint").alias("web_page_sk"),
      F.trim(F.col("wp_web_page_id")).cast("string").alias("web_page_id"),
      F.coalesce(F.trim(F.col("wp_type")), F.lit("unknown")).cast("string").alias("page_type"),
      F.trim(F.col("wp_url")).cast("string").alias("page_url"),
      (F.upper(F.trim(F.col("wp_autogen_flag"))) == F.lit("Y")).cast("boolean").alias("is_autogenerated"),
      F.col("wp_char_count").cast("int").alias("character_count"),
      F.col("wp_link_count").cast("int").alias("link_count"),
      F.col("wp_image_count").cast("int").alias("image_count"),
      F.col("wp_max_ad_count").cast("int").alias("max_ad_count"),
      F.col("_batch_id").cast("int"),
      F.col("_ingested_at").cast("timestamp"),
      F.col("_source_file").cast("string"),
  )


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.dim_item",
    comment="Conformed product item dimension supplying item_category (grain: 1 row per item_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_item_key", "item_sk IS NOT NULL AND item_id IS NOT NULL")
def silver_dim_item():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.item")
  dedup = deduplicate_latest(raw, ["i_item_sk"])
  return dedup.select(
      F.col("i_item_sk").cast("bigint").alias("item_sk"),
      F.trim(F.col("i_item_id")).cast("string").alias("item_id"),
      F.trim(F.col("i_product_name")).cast("string").alias("product_name"),
      F.trim(F.col("i_item_desc")).cast("string").alias("item_description"),
      F.coalesce(F.trim(F.col("i_category")), F.lit("Uncategorized")).cast("string").alias("item_category"),
      F.trim(F.col("i_class")).cast("string").alias("item_class"),
      F.trim(F.col("i_brand")).cast("string").alias("brand_name"),
      F.trim(F.col("i_manufact")).cast("string").alias("manufacturer_name"),
      F.col("i_current_price").cast("decimal(10,2)").alias("current_price"),
      F.col("i_wholesale_cost").cast("decimal(10,2)").alias("wholesale_cost"),
      F.col("_batch_id").cast("int"),
      F.col("_ingested_at").cast("timestamp"),
      F.col("_source_file").cast("string"),
  )


# ==============================================================================
# 2. Customer SCD Type 2 via AUTO CDC (Preferred Flag & Email History >2 Versions)
# ==============================================================================


@dp.temporary_view(
    name="stg_customer_cdc",
    comment="Streaming CDC staging view over bronze.customer with batch-aligned effective dates.",
)
def stg_customer_cdc():
  return (
      spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.customer")
      .filter(F.col("c_customer_sk").isNotNull())
      .select(
          F.col("c_customer_sk").cast("bigint").alias("customer_sk"),
          F.trim(F.col("c_customer_id")).cast("string").alias("customer_id"),
          F.trim(F.col("c_salutation")).cast("string").alias("salutation"),
          F.trim(F.col("c_first_name")).cast("string").alias("first_name"),
          F.trim(F.col("c_last_name")).cast("string").alias("last_name"),
          F.trim(
              F.concat_ws(" ", F.trim(F.col("c_first_name")), F.trim(F.col("c_last_name")))
          ).cast("string").alias("customer_full_name"),
          F.trim(F.col("c_email_address")).cast("string").alias("customer_email"),
          F.coalesce(F.upper(F.trim(F.col("c_preferred_cust_flag"))), F.lit("N"))
          .cast("string")
          .alias("preferred_customer_flag"),
          (F.upper(F.trim(F.col("c_preferred_cust_flag"))) == F.lit("Y"))
          .cast("boolean")
          .alias("is_preferred_customer"),
          F.col("c_birth_year").cast("int").alias("birth_year"),
          F.trim(F.col("c_birth_country")).cast("string").alias("birth_country"),
          # Align CDC wave effective dates with TPC-DS transaction years (Batch 1->1990, Batch 2->1999, Batch 3->2000...)
          F.when(F.col("_batch_id") <= 1, F.to_date(F.lit("1990-01-01")))
          .otherwise(F.make_date(F.lit(1997) + F.col("_batch_id").cast("int"), F.lit(1), F.lit(1)))
          .alias("effective_date"),
          F.col("_batch_id").cast("int"),
          F.col("_ingested_at").cast("timestamp"),
          F.col("_source_file").cast("string"),
      )
  )


dp.create_streaming_table(
    name=f"{CATALOG}.{SILVER_SCHEMA}.dim_customer",
    comment="SCD Type 2 customer dimension tracking preferred_customer_flag and customer_email across batches.",
    table_properties={"quality": "silver"},
)

_cdc_fn = getattr(dp, "create_auto_cdc_flow", None) or getattr(dp, "apply_changes")
_cdc_fn(
    target=f"{CATALOG}.{SILVER_SCHEMA}.dim_customer",
    source="stg_customer_cdc",
    keys=["customer_sk"],
    sequence_by=F.col("effective_date"),
    except_column_list=["effective_date"],
    stored_as_scd_type=2,
    track_history_column_list=[
        "preferred_customer_flag",
        "is_preferred_customer",
        "customer_email",
    ],
)


# ==============================================================================
# 3. Web Sales Fact: Silver Validation + Ship-Delay Outlier & Duplicate Quarantine
# ==============================================================================

SALES_RULE_KEYS = (
    "order_number IS NOT NULL AND item_sk IS NOT NULL "
    "AND customer_sk IS NOT NULL AND web_site_sk IS NOT NULL"
)
SALES_RULE_AMOUNTS = (
    "quantity IS NOT NULL AND quantity > 0 "
    "AND sales_price IS NOT NULL AND sales_price >= 0 "
    "AND net_paid IS NOT NULL AND net_paid >= 0"
)
SALES_RULE_SHIP_DELAY = (
    "sold_date IS NOT NULL AND ship_date IS NOT NULL AND ship_date >= sold_date"
)
SALES_RULE_UNIQUE = "_record_occurrence = 1"


@dp.temporary_view(
    name="v_web_sales_staged",
    comment="Typed web_sales rows enriched with calendar dates and deterministic duplicate rank.",
)
def v_web_sales_staged():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.web_sales")
  dates = spark.read.table(f"{CATALOG}.{SILVER_SCHEMA}.dim_date").select(
      "date_sk", "calendar_date"
  )

  typed = (
      raw.join(
          dates.withColumnRenamed("date_sk", "_sold_sk").withColumnRenamed("calendar_date", "sold_date"),
          F.col("ws_sold_date_sk").cast("bigint") == F.col("_sold_sk"),
          "left",
      )
      .drop("_sold_sk")
      .join(
          dates.withColumnRenamed("date_sk", "_ship_sk").withColumnRenamed("calendar_date", "ship_date"),
          F.col("ws_ship_date_sk").cast("bigint") == F.col("_ship_sk"),
          "left",
      )
      .drop("_ship_sk")
      .select(
          F.col("ws_order_number").cast("bigint").alias("order_number"),
          F.col("ws_item_sk").cast("bigint").alias("item_sk"),
          F.col("ws_bill_customer_sk").cast("bigint").alias("customer_sk"),
          F.col("ws_ship_customer_sk").cast("bigint").alias("ship_customer_sk"),
          F.col("ws_web_site_sk").cast("bigint").alias("web_site_sk"),
          F.col("ws_web_page_sk").cast("bigint").alias("web_page_sk"),
          F.col("ws_promo_sk").cast("bigint").alias("promo_sk"),
          F.col("ws_sold_date_sk").cast("bigint").alias("sold_date_sk"),
          F.col("ws_ship_date_sk").cast("bigint").alias("ship_date_sk"),
          F.col("sold_date").cast("date"),
          F.col("ship_date").cast("date"),
          F.datediff(F.col("ship_date"), F.col("sold_date")).cast("int").alias("ship_delay_days"),
          F.col("ws_quantity").cast("int").alias("quantity"),
          F.col("ws_wholesale_cost").cast("decimal(12,2)").alias("wholesale_cost"),
          F.col("ws_list_price").cast("decimal(12,2)").alias("list_price"),
          F.col("ws_sales_price").cast("decimal(12,2)").alias("sales_price"),
          F.col("ws_ext_sales_price").cast("decimal(12,2)").alias("extended_sales_price"),
          F.col("ws_ext_discount_amt").cast("decimal(12,2)").alias("discount_amount"),
          F.col("ws_coupon_amt").cast("decimal(12,2)").alias("coupon_amount"),
          F.col("ws_ext_ship_cost").cast("decimal(12,2)").alias("shipping_cost"),
          F.col("ws_net_paid").cast("decimal(12,2)").alias("net_paid"),
          F.col("ws_net_paid_inc_tax").cast("decimal(12,2)").alias("net_paid_inc_tax"),
          F.col("ws_net_profit").cast("decimal(12,2)").alias("net_profit"),
          F.col("_batch_id").cast("int"),
          F.col("_ingested_at").cast("timestamp"),
          F.col("_source_file").cast("string"),
      )
  )

  # Prioritize valid payloads when ranking duplicates so clean copy gets _record_occurrence = 1
  payload_valid_expr = F.expr(f"({SALES_RULE_KEYS}) AND ({SALES_RULE_AMOUNTS}) AND ({SALES_RULE_SHIP_DELAY})")
  key_present = F.col("order_number").isNotNull() & F.col("item_sk").isNotNull()
  dedup_win = Window.partitionBy("order_number", "item_sk").orderBy(
      F.when(payload_valid_expr, F.lit(0)).otherwise(F.lit(1)).asc(),
      F.col("_batch_id").asc_nulls_last(),
      F.col("_ingested_at").asc_nulls_last(),
      F.col("_source_file").asc_nulls_last(),
  )

  return typed.withColumn(
      "_record_occurrence",
      F.when(key_present, F.row_number().over(dedup_win)).otherwise(F.lit(1)).cast("int"),
  )


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.web_sales",
    comment="Validated, deduplicated web sales fact lines (grain: 1 row per order_number, item_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("has_batch_lineage", "_batch_id IS NOT NULL AND _source_file IS NOT NULL")
@dp.expect("has_promo_reference", "promo_sk IS NOT NULL")
@dp.expect_or_drop("valid_business_keys", SALES_RULE_KEYS)
@dp.expect_or_drop("valid_monetary_and_qty", SALES_RULE_AMOUNTS)
@dp.expect_or_drop("valid_ship_delay_not_before_sold", SALES_RULE_SHIP_DELAY)
@dp.expect_or_drop("unique_sales_order_item_key", SALES_RULE_UNIQUE)
def silver_web_sales():
  return spark.read.table("v_web_sales_staged")


@dp.materialized_view(
    name=f"{CATALOG}.{OPS_SCHEMA}.quarantine_web_sales",
    comment="Quarantined web_sales rows dropped from Silver (null keys, negative amounts, ship-before-sold outliers, duplicates).",
    table_properties={"quality": "quarantine"},
)
def ops_quarantine_web_sales():
  df = spark.read.table("v_web_sales_staged")
  all_pass = f"(({SALES_RULE_KEYS}) AND ({SALES_RULE_AMOUNTS}) AND ({SALES_RULE_SHIP_DELAY}) AND ({SALES_RULE_UNIQUE}))"

  reasons = F.array_compact(
      F.array(
          F.when(~F.expr(SALES_RULE_KEYS), F.lit("INVALID_BUSINESS_KEYS")),
          F.when(~F.expr(SALES_RULE_AMOUNTS), F.lit("NEGATIVE_AMOUNT_OR_QTY")),
          F.when(~F.expr(SALES_RULE_SHIP_DELAY), F.lit("SHIP_DATE_BEFORE_SOLD_DATE")),
          F.when(~F.expr(SALES_RULE_UNIQUE), F.lit("DUPLICATE_ORDER_ITEM_KEY")),
      )
  )

  return (
      df.where(f"NOT ({all_pass})")
      .withColumn("quarantine_reasons", reasons)
      .withColumn("quarantined_at", F.current_timestamp())
  )


# ==============================================================================
# 4. Web Returns Fact: Silver Validation + Duplicate & Invalid Return Quarantine
# ==============================================================================

RETURNS_RULE_KEYS = (
    "order_number IS NOT NULL AND item_sk IS NOT NULL AND returned_date IS NOT NULL"
)
RETURNS_RULE_AMOUNTS = (
    "return_quantity IS NOT NULL AND return_quantity > 0 "
    "AND return_amount IS NOT NULL AND return_amount >= 0"
)
RETURNS_RULE_UNIQUE = "_record_occurrence = 1"


@dp.temporary_view(
    name="v_web_returns_staged",
    comment="Typed web_returns rows enriched with returned_date and deterministic duplicate rank.",
)
def v_web_returns_staged():
  raw = spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.web_returns")
  dates = spark.read.table(f"{CATALOG}.{SILVER_SCHEMA}.dim_date").select(
      "date_sk", "calendar_date"
  )

  typed = (
      raw.join(
          dates.withColumnRenamed("date_sk", "_ret_sk").withColumnRenamed("calendar_date", "returned_date"),
          F.col("wr_returned_date_sk").cast("bigint") == F.col("_ret_sk"),
          "left",
      )
      .drop("_ret_sk")
      .select(
          F.col("wr_order_number").cast("bigint").alias("order_number"),
          F.col("wr_item_sk").cast("bigint").alias("item_sk"),
          F.col("wr_refunded_customer_sk").cast("bigint").alias("refunded_customer_sk"),
          F.col("wr_returning_customer_sk").cast("bigint").alias("returning_customer_sk"),
          F.col("wr_web_page_sk").cast("bigint").alias("web_page_sk"),
          F.col("wr_reason_sk").cast("bigint").alias("return_reason_sk"),
          F.col("wr_returned_date_sk").cast("bigint").alias("returned_date_sk"),
          F.col("returned_date").cast("date"),
          F.col("wr_return_quantity").cast("int").alias("return_quantity"),
          F.col("wr_return_amt").cast("decimal(12,2)").alias("return_amount"),
          F.col("wr_return_tax").cast("decimal(12,2)").alias("return_tax"),
          F.col("wr_return_amt_inc_tax").cast("decimal(12,2)").alias("return_amount_inc_tax"),
          F.col("wr_fee").cast("decimal(12,2)").alias("return_fee"),
          F.col("wr_return_ship_cost").cast("decimal(12,2)").alias("return_ship_cost"),
          F.col("wr_refunded_cash").cast("decimal(12,2)").alias("refunded_cash"),
          F.col("wr_reversed_charge").cast("decimal(12,2)").alias("reversed_charge"),
          F.col("wr_account_credit").cast("decimal(12,2)").alias("account_credit"),
          F.col("wr_net_loss").cast("decimal(12,2)").alias("return_net_loss"),
          F.col("_batch_id").cast("int"),
          F.col("_ingested_at").cast("timestamp"),
          F.col("_source_file").cast("string"),
      )
  )

  payload_valid_expr = F.expr(f"({RETURNS_RULE_KEYS}) AND ({RETURNS_RULE_AMOUNTS})")
  key_present = F.col("order_number").isNotNull() & F.col("item_sk").isNotNull()
  dedup_win = Window.partitionBy("order_number", "item_sk").orderBy(
      F.when(payload_valid_expr, F.lit(0)).otherwise(F.lit(1)).asc(),
      F.col("_batch_id").asc_nulls_last(),
      F.col("_ingested_at").asc_nulls_last(),
      F.col("_source_file").asc_nulls_last(),
  )

  return typed.withColumn(
      "_record_occurrence",
      F.when(key_present, F.row_number().over(dedup_win)).otherwise(F.lit(1)).cast("int"),
  )


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.web_returns",
    comment="Validated, deduplicated web returns fact lines (grain: 1 row per order_number, item_sk).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("has_batch_lineage", "_batch_id IS NOT NULL AND _source_file IS NOT NULL")
@dp.expect("has_return_reason", "return_reason_sk IS NOT NULL")
@dp.expect_or_drop("valid_return_keys", RETURNS_RULE_KEYS)
@dp.expect_or_drop("valid_return_amounts_and_qty", RETURNS_RULE_AMOUNTS)
@dp.expect_or_drop("unique_return_order_item_key", RETURNS_RULE_UNIQUE)
def silver_web_returns():
  return spark.read.table("v_web_returns_staged")


@dp.materialized_view(
    name=f"{CATALOG}.{OPS_SCHEMA}.quarantine_web_returns",
    comment="Quarantined web_returns rows dropped from Silver (null keys, negative return amounts, duplicates).",
    table_properties={"quality": "quarantine"},
)
def ops_quarantine_web_returns():
  df = spark.read.table("v_web_returns_staged")
  all_pass = f"(({RETURNS_RULE_KEYS}) AND ({RETURNS_RULE_AMOUNTS}) AND ({RETURNS_RULE_UNIQUE}))"

  reasons = F.array_compact(
      F.array(
          F.when(~F.expr(RETURNS_RULE_KEYS), F.lit("INVALID_RETURN_KEYS")),
          F.when(~F.expr(RETURNS_RULE_AMOUNTS), F.lit("NEGATIVE_RETURN_AMOUNT_OR_QTY")),
          F.when(~F.expr(RETURNS_RULE_UNIQUE), F.lit("DUPLICATE_RETURN_ORDER_ITEM_KEY")),
      )
  )

  return (
      df.where(f"NOT ({all_pass})")
      .withColumn("quarantine_reasons", reasons)
      .withColumn("quarantined_at", F.current_timestamp())
  )