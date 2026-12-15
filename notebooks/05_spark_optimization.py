# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Spark APIs & RDD Operations
# MAGIC
# MAGIC Demonstrates Spark APIs on the NYC Taxi dataset: DataFrames, Spark SQL,
# MAGIC and low-level RDD transformations/actions (`map`, `reduceByKey`, `collect`)
# MAGIC where supported by compute.

# COMMAND ----------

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
# MAGIC ## Spark APIs Demonstration (DataFrames, Spark SQL, and RDDs)

# COMMAND ----------

from pyspark.sql import functions as F

silver_df = spark.table(silver_trips_table)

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
