# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Layer: Business Analytics Tables
# MAGIC
# MAGIC Precomputes the five Gold analytical Delta tables (`gold_daily_revenue`, `gold_hourly_trips`,
# MAGIC `gold_zone_analysis`, `gold_payment_analysis`, `gold_trip_metrics`) from the Silver table.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
project_root_param = dbutils.widgets.get("project_root").strip()

candidates = [Path(project_root_param)] if project_root_param else []
candidates.extend([Path.cwd(), Path.cwd().parent, Path.cwd().parent.parent])
for candidate in candidates:
    if (candidate / "src" / "transformations.py").exists():
        if str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
        break

from src.transformations import (
    compute_gold_daily_revenue,
    compute_gold_hourly_trips,
    compute_gold_payment_analysis,
    compute_gold_trip_metrics,
    compute_gold_zone_analysis,
)

silver_trips_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips`"
silver_df = spark.table(silver_trips_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1–6: Build & Save Gold Delta Tables

# COMMAND ----------

gold_tables = {
    "gold_daily_revenue": compute_gold_daily_revenue(silver_df),
    "gold_hourly_trips": compute_gold_hourly_trips(silver_df),
    "gold_zone_analysis": compute_gold_zone_analysis(silver_df),
    "gold_payment_analysis": compute_gold_payment_analysis(silver_df),
    "gold_trip_metrics": compute_gold_trip_metrics(silver_df),
}

for table_name, agg_df in gold_tables.items():
    full_name = f"`{catalog_name}`.`{gold_schema}`.`{table_name}`"
    (
        agg_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    print(f"Saved {full_name}: {spark.table(full_name).count():,} rows")
