# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze Layer: Raw Data Ingestion
# MAGIC
# MAGIC Creates the Unity Catalog namespace (`catalog.bronze`, `silver`, `gold`), enforces explicit
# MAGIC `StructType` alignment on raw Parquet files and Taxi Zone Lookup CSV, preserves raw records
# MAGIC unchanged, and appends ingestion metadata (`ingestion_timestamp`, `source_file`, `ingestion_date`, `batch_id`).

# COMMAND ----------

import sys
import uuid
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("raw_data_path", "/Volumes/nyc_taxi/bronze/raw_files", "Raw Data Directory")
dbutils.widgets.text("parquet_glob", "yellow_tripdata_2024-*.parquet", "Parquet Glob Pattern")
dbutils.widgets.text("zone_lookup_file", "taxi_zone_lookup.csv", "Taxi Zone Lookup CSV")
dbutils.widgets.text("batch_id", "", "Batch ID (leave blank for auto UUID)")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
raw_data_path = dbutils.widgets.get("raw_data_path").rstrip("/")
parquet_glob = dbutils.widgets.get("parquet_glob").strip()
zone_lookup_file = dbutils.widgets.get("zone_lookup_file").strip()
batch_id = dbutils.widgets.get("batch_id").strip() or f"batch-{uuid.uuid4().hex[:12]}"
project_root_param = dbutils.widgets.get("project_root").strip()

# Locate repository root containing src/transformations.py
candidates = [Path(project_root_param)] if project_root_param else []
candidates.extend([Path.cwd(), Path.cwd().parent, Path.cwd().parent.parent])
for candidate in candidates:
    if (candidate / "src" / "transformations.py").exists():
        if str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
        break

from pyspark.sql import functions as F
from src.transformations import TAXI_ZONE_SCHEMA, YELLOW_TAXI_RAW_SCHEMA, normalize_raw_columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Catalog & Medallion Schemas

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog_name}`")
except Exception as exc:
    print(f"Skipping CREATE CATALOG (using existing catalog '{catalog_name}'): {exc}")

for schema_name in (bronze_schema, silver_schema, gold_schema):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{schema_name}`")

print(f"Verified namespace `{catalog_name}` schemas: {bronze_schema}, {silver_schema}, {gold_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 & 3: Ingest Raw Parquet & Preserve Ingestion Metadata

# COMMAND ----------

parquet_source_path = f"{raw_data_path}/{parquet_glob}"
zone_source_path = f"{raw_data_path}/{zone_lookup_file}"

raw_trips_df = spark.read.option("mergeSchema", "true").parquet(parquet_source_path)

# Use _metadata.file_path when available (Unity Catalog Volumes), fallback to input_file_name()
if "_metadata" in raw_trips_df.columns:
    source_file_col = F.col("_metadata.file_path")
else:
    source_file_col = F.input_file_name()

bronze_trips_df = (
    normalize_raw_columns(raw_trips_df, target_schema=YELLOW_TAXI_RAW_SCHEMA)
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", source_file_col)
    .withColumn("ingestion_date", F.current_date())
    .withColumn("batch_id", F.lit(batch_id))
)

bronze_trips_table = f"`{catalog_name}`.`{bronze_schema}`.`yellow_taxi_trips`"
(
    bronze_trips_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(bronze_trips_table)
)

# Ingest Taxi Zone Lookup CSV into Bronze with explicit StructType schema
raw_zone_df = (
    spark.read.option("header", "true")
    .schema(TAXI_ZONE_SCHEMA)
    .csv(zone_source_path)
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("ingestion_date", F.current_date())
    .withColumn("batch_id", F.lit(batch_id))
)

bronze_zone_table = f"`{catalog_name}`.`{bronze_schema}`.`taxi_zone_lookup`"
(
    raw_zone_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(bronze_zone_table)
)

# COMMAND ----------

bronze_count = spark.table(bronze_trips_table).count()
zone_count = spark.table(bronze_zone_table).count()
print(f"Bronze ingestion complete (batch_id={batch_id}):")
print(f"  - {bronze_trips_table}: {bronze_count:,} records")
print(f"  - {bronze_zone_table}: {zone_count:,} zones")
display(spark.table(bronze_trips_table).limit(5))
