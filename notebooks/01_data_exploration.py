# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Data Exploration (NYC Yellow Taxi Jan–Mar 2024)
# MAGIC
# MAGIC Inspects the raw monthly Parquet files and Taxi Zone Lookup CSV, validates schemas across months,
# MAGIC generates summary statistics, and quantifies data quality anomalies prior to Bronze ingestion.

# COMMAND ----------

dbutils.widgets.text("raw_data_path", "/Volumes/nyc_taxi/bronze/raw_files", "Raw Data Directory")
dbutils.widgets.text("jan_file", "yellow_tripdata_2024-01.parquet", "January Parquet File")
dbutils.widgets.text("feb_file", "yellow_tripdata_2024-02.parquet", "February Parquet File")
dbutils.widgets.text("mar_file", "yellow_tripdata_2024-03.parquet", "March Parquet File")
dbutils.widgets.text("zone_lookup_file", "taxi_zone_lookup.csv", "Taxi Zone Lookup CSV")

raw_data_path = dbutils.widgets.get("raw_data_path").rstrip("/")
jan_path = f"{raw_data_path}/{dbutils.widgets.get('jan_file')}"
feb_path = f"{raw_data_path}/{dbutils.widgets.get('feb_file')}"
mar_path = f"{raw_data_path}/{dbutils.widgets.get('mar_file')}"
zone_path = f"{raw_data_path}/{dbutils.widgets.get('zone_lookup_file')}"

print(f"Exploring files in: {raw_data_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Load Monthly Parquet Files & Inspect Individual Schemas

# COMMAND ----------

df_jan = spark.read.parquet(jan_path)
df_feb = spark.read.parquet(feb_path)
df_mar = spark.read.parquet(mar_path)

print("=== January 2024 Schema ===")
df_jan.printSchema()
print("=== February 2024 Schema ===")
df_feb.printSchema()
print("=== March 2024 Schema ===")
df_mar.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Combine Monthly Datasets Safely
# MAGIC Normalize case-variant column names (e.g., `airport_fee` vs `Airport_fee`) before `unionByName`.

# COMMAND ----------

from pyspark.sql import functions as F


def _canonicalize_columns(df):
    for col_name in df.columns:
        if col_name.lower() == "airport_fee" and col_name != "Airport_fee":
            df = df.withColumnRenamed(col_name, "Airport_fee")
    return df


df_jan = _canonicalize_columns(df_jan)
df_feb = _canonicalize_columns(df_feb)
df_mar = _canonicalize_columns(df_mar)

df = df_jan.unionByName(df_feb, allowMissingColumns=True).unionByName(
    df_mar, allowMissingColumns=True
)

zone_df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(zone_path)
)

print(f"Combined record count: {df.count():,}")
print(f"Taxi Zone Lookup count: {zone_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Explore Dataset Structure & Distributions

# COMMAND ----------

df.show(10, truncate=False)
df.printSchema()
df.describe(
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
).show()

# COMMAND ----------

# Null counts per column
null_counts = df.select(
    [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns]
)
display(null_counts)

# COMMAND ----------

# Timestamp, distance, and amount bounds
bounds_df = df.agg(
    F.min("tpep_pickup_datetime").alias("min_pickup"),
    F.max("tpep_pickup_datetime").alias("max_pickup"),
    F.min("tpep_dropoff_datetime").alias("min_dropoff"),
    F.max("tpep_dropoff_datetime").alias("max_dropoff"),
    F.min("trip_distance").alias("min_distance"),
    F.max("trip_distance").alias("max_distance"),
    F.min("fare_amount").alias("min_fare"),
    F.max("fare_amount").alias("max_fare"),
    F.min("total_amount").alias("min_total"),
    F.max("total_amount").alias("max_total"),
)
display(bounds_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Investigate Key Data Quality Questions

# COMMAND ----------

total_rows = df.count()
distinct_rows = df.dropDuplicates().count()
exact_duplicates = total_rows - distinct_rows

valid_zone_ids = [r[0] for r in zone_df.select("LocationID").distinct().collect() if r[0] is not None]

dq_summary = df.agg(
    F.count("*").alias("total_records"),
    F.sum(F.when(F.col("tpep_pickup_datetime").isNull(), 1).otherwise(0)).alias("missing_pickup_ts"),
    F.sum(F.when(F.col("tpep_dropoff_datetime").isNull(), 1).otherwise(0)).alias("missing_dropoff_ts"),
    F.sum(
        F.when(F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"), 1).otherwise(0)
    ).alias("dropoff_before_pickup"),
    F.sum(F.when(F.col("fare_amount") < 0, 1).otherwise(0)).alias("negative_fare_amount"),
    F.sum(F.when(F.col("trip_distance") < 0, 1).otherwise(0)).alias("negative_trip_distance"),
    F.sum(F.when(F.col("trip_distance") == 0, 1).otherwise(0)).alias("zero_distance_trips"),
    F.sum(
        F.when(
            F.col("passenger_count").isNotNull()
            & ((F.col("passenger_count") <= 0) | (F.col("passenger_count") > 9)),
            1,
        ).otherwise(0)
    ).alias("unreasonable_passenger_count"),
    F.sum(
        F.when(
            F.col("PULocationID").isNull()
            | F.col("DOLocationID").isNull()
            | (~F.col("PULocationID").isin(valid_zone_ids))
            | (~F.col("DOLocationID").isin(valid_zone_ids)),
            1,
        ).otherwise(0)
    ).alias("invalid_or_missing_location_id"),
).withColumn("exact_duplicate_records", F.lit(exact_duplicates))

display(dq_summary)
