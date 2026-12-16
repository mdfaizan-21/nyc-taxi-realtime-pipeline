# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Streaming Pipeline: Local Docker Kafka (via TCP Tunnel) -> Medallion Delta
# MAGIC
# MAGIC Consumes simulated real-time taxi trip JSON events from a local Docker Apache Kafka
# MAGIC broker exposed through a TCP tunnel (`ngrok` / `Pinggy`), writes raw events to Bronze Delta,
# MAGIC applies identical `src.transformations` validation, watermarking, `trip_id` deduplication,
# MAGIC quarantine routing, and Taxi Zone enrichment into Silver Delta, and produces Gold streaming
# MAGIC windowed & incremental `MERGE` aggregations.
# MAGIC
# MAGIC > **Compute Compatibility:** Uses `.trigger(availableNow=True)` by default for Databricks Free
# MAGIC > Edition Serverless compute. Commented `.trigger(processingTime="10 seconds")` options are
# MAGIC > included for continuous classic-compute streaming.

# COMMAND ----------

import sys
import time
import uuid
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text(
    "kafka_bootstrap_servers",
    "0.tcp.in.ngrok.io:14321",
    "Kafka Tunnel Bootstrap Servers (host:port)",
)
dbutils.widgets.text("kafka_topic", "taxi-trips", "Kafka Topic Name")
dbutils.widgets.dropdown(
    "starting_offsets",
    "earliest",
    ["earliest", "latest"],
    "Initial Kafka Starting Offsets (used when checkpoint is new)",
)
dbutils.widgets.text(
    "checkpoint_base_path",
    "/Volumes/nyc_taxi/bronze/checkpoints/streaming",
    "Durable Checkpoint Base Directory",
)
dbutils.widgets.text("watermark_delay", "10 minutes", "Event-Time Watermark Delay")
dbutils.widgets.text("max_passengers", "9", "Max Valid Passenger Count")
dbutils.widgets.dropdown("fail_on_data_loss", "false", ["false", "true"], "Kafka failOnDataLoss")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
kafka_bootstrap_servers = dbutils.widgets.get("kafka_bootstrap_servers").strip()
kafka_topic = dbutils.widgets.get("kafka_topic").strip()
starting_offsets = dbutils.widgets.get("starting_offsets").strip()
checkpoint_base_path = dbutils.widgets.get("checkpoint_base_path").rstrip("/")
watermark_delay = dbutils.widgets.get("watermark_delay").strip()
max_passengers = int(dbutils.widgets.get("max_passengers").strip())
fail_on_data_loss = dbutils.widgets.get("fail_on_data_loss").strip()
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
from src.transformations import (
    add_derived_columns,
    build_data_quality_metrics_df,
    deduplicate_streaming_trips,
    enrich_with_taxi_zones,
    extract_location_ids,
    parse_kafka_trip_json,
    validate_and_split_trips,
)

# COMMAND ----------

# Fully qualified Unity Catalog table names
bronze_stream_table = f"`{catalog_name}`.`{bronze_schema}`.`yellow_taxi_trips_stream`"
bronze_zone_table = f"`{catalog_name}`.`{bronze_schema}`.`taxi_zone_lookup`"
silver_stream_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips_stream`"
silver_quarantine_table = f"`{catalog_name}`.`{silver_schema}`.`quarantined_trips_stream`"
dq_metrics_table = f"`{catalog_name}`.`{silver_schema}`.`data_quality_metrics`"
gold_hourly_stream_table = f"`{catalog_name}`.`{gold_schema}`.`gold_streaming_hourly_metrics`"
gold_zone_stream_table = f"`{catalog_name}`.`{gold_schema}`.`gold_streaming_zone_metrics`"

# Checkpoint paths isolated per streaming query
cp_bronze = f"{checkpoint_base_path}/bronze_yellow_taxi_stream"
cp_silver_valid = f"{checkpoint_base_path}/silver_valid_stream"
cp_silver_quarantine = f"{checkpoint_base_path}/silver_quarantine_stream"
cp_gold_hourly = f"{checkpoint_base_path}/gold_hourly_stream"
cp_gold_zone = f"{checkpoint_base_path}/gold_zone_stream"

run_batch_id = f"stream-{uuid.uuid4().hex[:12]}"
pipeline_start = time.monotonic()

print(f"Starting streaming run {run_batch_id} | Kafka={kafka_bootstrap_servers} | Topic={kafka_topic}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 & 6: Consume Kafka Topic & Write Raw Events to Bronze Streaming Delta

# COMMAND ----------

kafka_raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", kafka_topic)
    .option("startingOffsets", starting_offsets)
    .option("failOnDataLoss", fail_on_data_loss)
    .load()
)

bronze_stream_df = kafka_raw_df.select(
    F.col("topic").alias("kafka_topic"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("raw_json"),
    F.current_timestamp().alias("ingestion_timestamp"),
    F.current_date().alias("ingestion_date"),
)

bronze_query = (
    bronze_stream_df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", cp_bronze)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    # .trigger(processingTime="10 seconds")  # Use on classic compute for continuous micro-batches
    .toTable(bronze_stream_table)
)

bronze_query.awaitTermination()
print(f"Bronze streaming ingestion finished: {bronze_stream_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 & 7: Streaming Silver Transformation (JSON Parse, Validate, Watermark, Dedup, Enrich)

# COMMAND ----------

zone_df = spark.table(bronze_zone_table)
valid_location_ids = extract_location_ids(zone_df)

bronze_delta_stream = spark.readStream.table(bronze_stream_table)

# Parse JSON payloads; isolate malformed JSON into malformed_df
parsed_df, malformed_df = parse_kafka_trip_json(bronze_delta_stream, json_col="raw_json")

# Apply shared Silver validation rules (including mandatory trip_id for streaming dedup)
valid_raw_stream, invalid_business_df = validate_and_split_trips(
    parsed_df,
    valid_location_ids=valid_location_ids,
    max_passengers=max_passengers,
    require_trip_id=True,
)

# Apply event-time watermark and stateful deduplication on trip_id
deduped_stream = deduplicate_streaming_trips(
    valid_raw_stream,
    watermark_column="tpep_pickup_datetime",
    watermark_delay=watermark_delay,
    dedup_key="trip_id",
)

# Derive temporal/speed columns and enrich with Taxi Zone Lookup via broadcast join
silver_valid_stream = enrich_with_taxi_zones(add_derived_columns(deduped_stream), zone_df)

# Align malformed JSON and business-rule failures into a unified quarantine schema
quarantine_columns = [
    "raw_json",
    "trip_id",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "ingestion_timestamp",
    "rejection_reasons",
    "rejection_reason",
    "quarantined_timestamp",
]

unified_quarantine_stream = malformed_df.select(*quarantine_columns).unionByName(
    invalid_business_df.select(*quarantine_columns)
)

# COMMAND ----------

silver_valid_query = (
    silver_valid_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", cp_silver_valid)
    .option("mergeSchema", "true")
    .partitionBy("pickup_month")
    .trigger(availableNow=True)
    # .trigger(processingTime="10 seconds")  # Use on classic compute for continuous micro-batches
    .toTable(silver_stream_table)
)

silver_quarantine_query = (
    unified_quarantine_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", cp_silver_quarantine)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    # .trigger(processingTime="10 seconds")  # Use on classic compute for continuous micro-batches
    .toTable(silver_quarantine_table)
)

silver_valid_query.awaitTermination()
silver_quarantine_query.awaitTermination()
print(f"Silver streaming completed -> valid: {silver_stream_table}, quarantine: {silver_quarantine_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Gold Streaming Aggregations
# MAGIC 1. **Windowed Hourly Streaming Aggregation** (`gold_streaming_hourly_metrics`)
# MAGIC 2. **Idempotent Incremental Delta `MERGE`** (`gold_streaming_zone_metrics`) via `foreachBatch`

# COMMAND ----------

silver_delta_stream = spark.readStream.table(silver_stream_table)

# 1. Windowed 1-hour streaming aggregation by pickup borough
gold_hourly_stream_df = (
    silver_delta_stream.withWatermark("tpep_pickup_datetime", watermark_delay)
    .groupBy(
        F.window(F.col("tpep_pickup_datetime"), "1 hour").alias("time_window"),
        F.coalesce(F.col("pickup_borough"), F.lit("Unknown")).alias("pickup_borough"),
    )
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("avg_trip_duration_minutes"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    )
    .select(
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        F.col("pickup_borough"),
        F.col("total_trips"),
        F.col("total_revenue"),
        F.col("avg_fare"),
        F.col("avg_trip_duration_minutes"),
        F.col("avg_distance"),
    )
)

gold_hourly_query = (
    gold_hourly_stream_df.writeStream.format("delta")
    .outputMode("complete")
    .option("checkpointLocation", cp_gold_hourly)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    # .trigger(processingTime="10 seconds")  # Use on classic compute for continuous micro-batches
    .toTable(gold_hourly_stream_table)
)

# 2. Idempotent Delta MERGE per micro-batch for Top Pickup Zones
spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {gold_zone_stream_table} (
        PULocationID BIGINT,
        pickup_borough STRING,
        pickup_zone STRING,
        total_trips BIGINT,
        total_revenue DOUBLE,
        avg_fare DOUBLE,
        avg_trip_duration_minutes DOUBLE,
        last_event_timestamp TIMESTAMP,
        updated_at TIMESTAMP
    ) USING DELTA
    """
)


def merge_zone_metrics_batch(micro_batch_df, _batch_id: int) -> None:
    """Recompute affected pickup zones from Silver streaming Delta and MERGE idempotently."""
    batch_spark = micro_batch_df.sparkSession
    touched_zones = [
        row[0]
        for row in micro_batch_df.select("PULocationID")
        .where(F.col("PULocationID").isNotNull())
        .distinct()
        .collect()
    ]
    if not touched_zones:
        return

    zone_agg_df = (
        batch_spark.table(silver_stream_table)
        .where(F.col("PULocationID").isin(touched_zones))
        .groupBy("PULocationID", "pickup_borough", "pickup_zone")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_trip_duration_minutes"),
            F.max("tpep_pickup_datetime").alias("last_event_timestamp"),
        )
        .withColumn("updated_at", F.current_timestamp())
    )

    temp_view = f"_zone_merge_updates_{uuid.uuid4().hex[:8]}"
    zone_agg_df.createOrReplaceTempView(temp_view)

    batch_spark.sql(
        f"""
        MERGE INTO {gold_zone_stream_table} AS target
        USING {temp_view} AS source
        ON target.PULocationID = source.PULocationID
        WHEN MATCHED THEN UPDATE SET
            target.pickup_borough = source.pickup_borough,
            target.pickup_zone = source.pickup_zone,
            target.total_trips = source.total_trips,
            target.total_revenue = source.total_revenue,
            target.avg_fare = source.avg_fare,
            target.avg_trip_duration_minutes = source.avg_trip_duration_minutes,
            target.last_event_timestamp = source.last_event_timestamp,
            target.updated_at = source.updated_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )


gold_zone_query = (
    silver_delta_stream.writeStream.foreachBatch(merge_zone_metrics_batch)
    .option("checkpointLocation", cp_gold_zone)
    .trigger(availableNow=True)
    # .trigger(processingTime="10 seconds")  # Use on classic compute for continuous micro-batches
    .start()
)

gold_hourly_query.awaitTermination()
gold_zone_query.awaitTermination()
print(f"Gold streaming completed -> {gold_hourly_stream_table} & {gold_zone_stream_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Data Quality & Operational Metrics Audit

# COMMAND ----------

elapsed_seconds = time.monotonic() - pipeline_start

bronze_total = spark.table(bronze_stream_table).count()
silver_total = spark.table(silver_stream_table).count()
quarantine_total = spark.table(silver_quarantine_table).count()

# Estimate duplicates removed by stateful trip_id deduplication
bronze_parsed_all, _ = parse_kafka_trip_json(spark.table(bronze_stream_table))
bronze_valid_pre_dedup, _ = validate_and_split_trips(
    bronze_parsed_all,
    valid_location_ids=valid_location_ids,
    max_passengers=max_passengers,
    require_trip_id=True,
)
pre_dedup_count = bronze_valid_pre_dedup.count()
duplicate_count = max(0, pre_dedup_count - silver_total)

null_ts_count = bronze_parsed_all.where(
    F.col("tpep_pickup_datetime").isNull() | F.col("tpep_dropoff_datetime").isNull()
).count()

dq_metrics_df = build_data_quality_metrics_df(
    spark=spark,
    pipeline_name="streaming_kafka_medallion",
    batch_id=run_batch_id,
    total_received=bronze_total,
    valid_records=silver_total,
    rejected_records=quarantine_total,
    duplicate_records=duplicate_count,
    null_pickup_or_dropoff=null_ts_count,
    processing_duration_seconds=elapsed_seconds,
)

(
    dq_metrics_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(dq_metrics_table)
)

print(
    f"Streaming run complete in {elapsed_seconds:.2f}s | "
    f"bronze={bronze_total:,}, silver_valid={silver_total:,}, "
    f"quarantined={quarantine_total:,}, duplicates_deduped={duplicate_count:,}"
)

# COMMAND ----------

# Inspect Streaming Outputs & Quarantined Events
display(spark.table(gold_hourly_stream_table).orderBy(F.desc("window_start")))
display(spark.table(gold_zone_stream_table).orderBy(F.desc("total_trips")).limit(15))
display(
    spark.table(silver_quarantine_table)
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)
display(spark.table(dq_metrics_table).orderBy(F.desc("recorded_at")).limit(10))
