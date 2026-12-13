# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver Layer: Data Cleaning, Deduplication & Enrichment
# MAGIC
# MAGIC Reads Bronze Delta tables, cleans invalid records using shared `src.transformations`
# MAGIC functions, deduplicates exact matches, derives temporal/speed metrics, and enriches with
# MAGIC Taxi Zone Lookup via broadcast joins.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("max_passengers", "9", "Max Valid Passenger Count")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
max_passengers = int(dbutils.widgets.get("max_passengers").strip())
project_root_param = dbutils.widgets.get("project_root").strip()

candidates = [Path(project_root_param)] if project_root_param else []
candidates.extend([Path.cwd(), Path.cwd().parent, Path.cwd().parent.parent])
for candidate in candidates:
    if (candidate / "src" / "transformations.py").exists():
        if str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
        break

from src.transformations import (
    add_derived_columns,
    deduplicate_batch_trips,
    enrich_with_taxi_zones,
    extract_location_ids,
    filter_valid_trips,
)

# COMMAND ----------

bronze_trips_table = f"`{catalog_name}`.`{bronze_schema}`.`yellow_taxi_trips`"
bronze_zone_table = f"`{catalog_name}`.`{bronze_schema}`.`taxi_zone_lookup`"
silver_trips_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips`"

bronze_df = spark.table(bronze_trips_table)
zone_df = spark.table(bronze_zone_table)
valid_location_ids = extract_location_ids(zone_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1–4: Clean, Deduplicate, Derive & Enrich

# COMMAND ----------

valid_raw_df = filter_valid_trips(
    bronze_df,
    valid_location_ids=valid_location_ids,
    max_passengers=max_passengers,
)
deduped_df = deduplicate_batch_trips(valid_raw_df)
silver_df = enrich_with_taxi_zones(add_derived_columns(deduped_df), zone_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Persist Silver Clean Table

# COMMAND ----------

(
    silver_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("pickup_month")
    .saveAsTable(silver_trips_table)
)

print(f"Silver cleaning complete: {spark.table(silver_trips_table).count():,} records")
display(spark.table(silver_trips_table).limit(5))
