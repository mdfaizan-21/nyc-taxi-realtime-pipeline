# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Spark Optimization & Execution Plan Analysis
# MAGIC
# MAGIC Demonstrates practical Spark optimization techniques on the NYC Taxi dataset:
# MAGIC 1. Partitioning strategy (`pickup_month` vs over-partitioning by `pickup_date`)
# MAGIC 2. Caching reused DataFrames (with safe fallback on Serverless Spark Connect)
# MAGIC 3. Broadcast joins (`broadcast(zone_df)`) vs standard sort-merge/shuffle joins
# MAGIC 4. Execution plan inspection via `df.explain(True)`
# MAGIC 5. Spark APIs demonstration: DataFrames, Spark SQL, and RDDs (where supported by compute)

# COMMAND ----------

import time

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")

catalog_name = dbutils.widgets.get("catalog_name").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()

bronze_trips_table = f"`{catalog_name}`.`{bronze_schema}`.`yellow_taxi_trips`"
bronze_zone_table = f"`{catalog_name}`.`{bronze_schema}`.`taxi_zone_lookup`"
silver_trips_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips`"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Partitioning & Delta Layout Inspection

# COMMAND ----------

from pyspark.sql import functions as F

silver_df = spark.table(silver_trips_table)

# Verify partition distribution by pickup_month (avoids small-files problem from high-cardinality keys)
display(
    silver_df.groupBy("pickup_month")
    .agg(
        F.count("*").alias("record_count"),
        F.countDistinct("pickup_date").alias("distinct_days"),
    )
    .orderBy("pickup_month")
)

display(spark.sql(f"DESCRIBE DETAIL {silver_trips_table}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Caching Reused DataFrames

# COMMAND ----------

sample_df = silver_df.where(F.col("pickup_month") == "2024-01").select(
    "PULocationID", "DOLocationID", "fare_amount", "total_amount", "trip_distance"
)

try:
    t0 = time.monotonic()
    sample_df.cache()
    first_count = sample_df.count()  # materialize cache
    t1 = time.monotonic()
    cached_agg = sample_df.agg(F.avg("total_amount"), F.avg("trip_distance")).collect()
    t2 = time.monotonic()
    sample_df.unpersist()
    print(
        f"Cached count={first_count:,} materialized in {t1 - t0:.2f}s; "
        f"subsequent reuse ran in {t2 - t1:.2f}s (unpersisted)."
    )
except Exception as exc:
    # Databricks Serverless / Spark Connect manages caching transparently and disallows client .cache()
    print(f"Explicit .cache() is not supported on this compute mode (Serverless/Spark Connect): {exc}")
    t0 = time.monotonic()
    _ = sample_df.agg(F.count("*"), F.avg("total_amount")).collect()
    print(f"Serverless Photon/cache-managed execution completed in {time.monotonic() - t0:.2f}s.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 & 4: Broadcast Joins vs Shuffle Joins + Physical Execution Plans

# COMMAND ----------

zone_df = spark.table(bronze_zone_table).select("LocationID", "Borough", "Zone")
trips_subset = spark.table(bronze_trips_table).select("PULocationID", "fare_amount", "total_amount")

# Disable auto-broadcast temporarily only if Classic compute permits, to contrast plans
standard_join_df = trips_subset.hint("merge").join(
    zone_df, trips_subset.PULocationID == zone_df.LocationID, "left"
)
broadcast_join_df = trips_subset.join(
    F.broadcast(zone_df), trips_subset.PULocationID == zone_df.LocationID, "left"
)

print("=== Standard Shuffle/Sort-Merge Join Plan ===")
standard_join_df.explain(True)

print("=== Broadcast Hash Join Plan (Eliminates Large Table Shuffle) ===")
broadcast_join_df.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Spark APIs Demonstration (DataFrames, Spark SQL, and RDDs)

# COMMAND ----------

# 1. DataFrame API (primary processing abstraction)
df_borough_summary = (
    silver_df.groupBy("pickup_borough")
    .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
    .orderBy(F.desc("trips"))
)
df_borough_summary.show()

# 2. Spark SQL API (analytical queries)
spark.sql(
    f"""
    SELECT payment_type_name, COUNT(*) AS trips, ROUND(AVG(tip_amount), 2) AS avg_tip
    FROM {silver_trips_table}
    GROUP BY payment_type_name
    ORDER BY trips DESC
    """
).show()

# 3. RDD API (low-level distributed transformations/actions on Classic compute)
try:
    bounded_rdd = (
        silver_df.select("pickup_borough", "total_amount")
        .limit(10000)
        .rdd.map(lambda row: (row["pickup_borough"] or "Unknown", float(row["total_amount"] or 0.0)))
        .reduceByKey(lambda a, b: a + b)
    )
    print("RDD reduceByKey sample (top 5 boroughs by revenue on 10k sample):")
    for borough, rev in sorted(bounded_rdd.collect(), key=lambda x: x[1], reverse=True)[:5]:
        print(f"  {borough}: ${rev:,.2f}")
except Exception as exc:
    print(f"RDD API (.rdd) is restricted on Databricks Serverless / Spark Connect: {exc}")
