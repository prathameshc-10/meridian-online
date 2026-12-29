# Bronze Layer: Incremental Auto Loader Ingestion for Meridian Online (Package 05)
# Pipeline: meridian_tNN_pipeline

try:
  from pyspark import pipelines as dp
except ImportError:
  import dlt as dp

from pyspark.sql import functions as F

# Read pipeline configuration parameters (set in Pipeline Settings -> Configuration)
CATALOG = spark.conf.get("meridian.catalog", "meridian_t07").strip()
SCHEMA_PREFIX = spark.conf.get("meridian.schema_prefix", "").strip()

LANDING_SCHEMA = f"{SCHEMA_PREFIX}landing"
BRONZE_SCHEMA = f"{SCHEMA_PREFIX}bronze"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/raw_files"

BRONZE_ENTITIES = {
    "web_sales": (
        "Append-only raw web sales order lines with Auto Loader file lineage"
    ),
    "web_returns": (
        "Append-only raw web return lines with Auto Loader file lineage"
    ),
    "customer": (
        "Append-only raw customer snapshots and CDC change batches with lineage"
    ),
    "item": "Append-only raw item catalog dimension drops with lineage",
    "web_site": "Append-only raw web site dimension drops with lineage",
    "web_page": "Append-only raw web page dimension drops with lineage",
    "date_dim": "Append-only raw calendar date dimension drops with lineage",
}


def register_bronze_streaming_table(entity_name: str, table_comment: str):
  """Factory function avoiding Python late-binding closure issues across @dp.table decorators."""
  source_path = f"{VOLUME_ROOT}/{entity_name}"
  full_table_name = f"{CATALOG}.{BRONZE_SCHEMA}.{entity_name}"

  @dp.table(
      name=full_table_name,
      comment=table_comment,
      table_properties={"quality": "bronze"},
  )
  def _ingest_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("pathGlobFilter", "*.parquet")
        .load(source_path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn(
            "_batch_id",
            F.regexp_extract(
                F.col("_metadata.file_path"), r"batch_(\d+)", 1
            ).cast("int"),
        )
    )


for _entity, _comment in BRONZE_ENTITIES.items():
  register_bronze_streaming_table(_entity, _comment)