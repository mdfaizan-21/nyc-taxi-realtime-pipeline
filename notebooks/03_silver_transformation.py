# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver Layer: Data Cleaning, Validation, Quarantine & Enrichment
# MAGIC
# MAGIC Reads Bronze Delta tables, validates mandatory fields and business rules using shared
# MAGIC `src.transformations` functions, routes invalid rows to a quarantine Delta table with explicit
# MAGIC rejection reasons, deduplicates valid records, derives temporal/speed metrics, enriches with
# MAGIC Taxi Zone Lookup via broadcast joins, and logs Data Quality metrics.

# COMMAND ----------

import sys
import time
import uuid
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("max_passengers", "9", "Max Valid Passenger Count")
dbutils.widgets.text("batch_id", "", "Batch ID (optional)")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
max_passengers = int(dbutils.widgets.get("max_passengers").strip())
batch_id = dbutils.widgets.get("batch_id").strip() or f"silver-{uuid.uuid4().hex[:12]}"
project_root_param = dbutils.widgets.get("project_root").strip()

candidates = [Path(project_root_param)] if project_root_param else []
candidates.extend([Path.cwd(), Path.cwd().parent, Path.cwd().parent.parent])
for candidate in candidates:
    if (candidate / "src" / "transformations.py").exists():
        if str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
        break

from pyspark.sql import functions as F
from src.transformations import (
    add_derived_columns,
    build_data_quality_metrics_df,
    deduplicate_batch_trips,
    enrich_with_taxi_zones,
    extract_location_ids,
    validate_and_split_trips,
)

# COMMAND ----------

bronze_trips_table = f"`{catalog_name}`.`{bronze_schema}`.`yellow_taxi_trips`"
bronze_zone_table = f"`{catalog_name}`.`{bronze_schema}`.`taxi_zone_lookup`"
silver_trips_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips`"
quarantine_table = f"`{catalog_name}`.`{silver_schema}`.`quarantined_trips`"
dq_metrics_table = f"`{catalog_name}`.`{silver_schema}`.`data_quality_metrics`"

start_time = time.monotonic()

bronze_df = spark.table(bronze_trips_table)
zone_df = spark.table(bronze_zone_table)
valid_location_ids = extract_location_ids(zone_df)

total_received = bronze_df.count()
null_ts_count = bronze_df.where(
    F.col("tpep_pickup_datetime").isNull() | F.col("tpep_dropoff_datetime").isNull()
).count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1–5: Validate, Quarantine, Deduplicate, Derive & Enrich

# COMMAND ----------

valid_raw_df, rejected_df = validate_and_split_trips(
    bronze_df,
    valid_location_ids=valid_location_ids,
    max_passengers=max_passengers,
)

valid_pre_dedup_count = valid_raw_df.count()
rejected_count = rejected_df.count()

deduped_df = deduplicate_batch_trips(valid_raw_df)
valid_post_dedup_count = deduped_df.count()
duplicate_count = valid_pre_dedup_count - valid_post_dedup_count

silver_df = enrich_with_taxi_zones(add_derived_columns(deduped_df), zone_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Persist Silver Clean Table, Quarantined Records & DQ Metrics

# COMMAND ----------

(
    silver_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("pickup_month")
    .saveAsTable(silver_trips_table)
)

(
    rejected_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(quarantine_table)
)

elapsed_seconds = time.monotonic() - start_time
dq_df = build_data_quality_metrics_df(
    spark=spark,
    pipeline_name="batch_silver_transformation",
    batch_id=batch_id,
    total_received=total_received,
    valid_records=valid_post_dedup_count,
    rejected_records=rejected_count,
    duplicate_records=duplicate_count,
    null_pickup_or_dropoff=null_ts_count,
    processing_duration_seconds=elapsed_seconds,
)

(
    dq_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(dq_metrics_table)
)

print(
    f"Silver transformation complete in {elapsed_seconds:.2f}s | "
    f"received={total_received:,}, valid={valid_post_dedup_count:,}, "
    f"rejected={rejected_count:,}, duplicates_removed={duplicate_count:,}"
)

# COMMAND ----------

# Inspect top rejection reasons
display(
    spark.table(quarantine_table)
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)
display(spark.table(silver_trips_table).limit(5))
