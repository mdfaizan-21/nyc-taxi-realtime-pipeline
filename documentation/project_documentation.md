# Project Technical Documentation — NYC Taxi Trip Data Engineering

## 1. Architecture Overview

This repository implements an end-to-end **Batch** and **Simulated Real-Time Streaming** pipeline over the **NYC TLC Yellow Taxi Trip Records (Jan–Mar 2024)** and **Taxi Zone Lookup** datasets using the **Medallion Architecture (`Bronze -> Silver -> Gold`)** on Databricks Delta Lake.

```text
BATCH PIPELINE:
  NYC TLC Parquet (Jan–Mar 2024) + taxi_zone_lookup.csv
    └─> 02_bronze_ingestion      -> nyc_taxi.bronze.yellow_taxi_trips (+ taxi_zone_lookup)
    └─> 03_silver_transformation -> nyc_taxi.silver.yellow_taxi_trips
                                 -> nyc_taxi.silver.quarantined_trips
                                 -> nyc_taxi.silver.data_quality_metrics
    └─> 04_gold_analytics        -> nyc_taxi.gold.gold_daily_revenue
                                 -> nyc_taxi.gold.gold_hourly_trips
                                 -> nyc_taxi.gold.gold_zone_analysis
                                 -> nyc_taxi.gold.gold_payment_analysis
                                 -> nyc_taxi.gold.gold_trip_metrics

SIMULATED REAL-TIME STREAMING PIPELINE:
  Historical Parquet Files
    └─> producer/kafka_producer.py (localhost:9092, PLAINTEXT, UUIDv5 trip_id)
    └─> Local Docker Kafka (confluentinc/cp-kafka:7.6.1, topic: taxi-trips, 3 partitions)
    └─> TCP Tunnel (ngrok / Pinggy -> host port 9093)
    └─> 06_streaming_pipeline
          ├─ Bronze: nyc_taxi.bronze.yellow_taxi_trips_stream
          ├─ Silver: nyc_taxi.silver.yellow_taxi_trips_stream (watermark + trip_id dedup)
          │        & nyc_taxi.silver.quarantined_trips_stream (malformed JSON + DQ failures)
          └─ Gold:   nyc_taxi.gold.gold_streaming_hourly_metrics (1h window)
                   & nyc_taxi.gold.gold_streaming_zone_metrics (foreachBatch Delta MERGE)
```

---

## 2. Zero-Cost Local Docker Kafka & TCP Tunnel Networking

To eliminate paid managed Kafka clusters (such as Confluent Cloud), `docker/docker-compose.yml` configures a single-node KRaft Kafka broker with **dual `PLAINTEXT` listeners**:

| Listener | Bind Address | Advertised Address | Purpose |
| --- | --- | --- | --- |
| `INTERNAL` | `0.0.0.0:9092` | `localhost:9092` | Local Python producer & `kafka-topics` CLI |
| `EXTERNAL` | `0.0.0.0:9093` | `${KAFKA_TUNNEL_ADDRESS:-localhost:9093}` | Cloud Databricks Structured Streaming consumer via TCP tunnel |
| `CONTROLLER` | `0.0.0.0:29093` | Internal KRaft quorum | Single-node KRaft controller metadata |

Because free TCP tunnels (`ngrok tcp 9093` or `ssh -p 443 -R0:localhost:9093 tcp@a.pinggy.io`) assign a new public `host:port` whenever restarted, update `docker/.env` (`KAFKA_TUNNEL_ADDRESS=<host>:<port>`) and recreate the container (`docker compose up -d`) before running `06_streaming_pipeline`.

> **Production Security Note:** Local development uses `PLAINTEXT` over an ephemeral tunnel with no hardcoded secrets. Production deployments should use `SASL_SSL` / mTLS with credentials stored in Databricks Secrets.

---

## 3. Shared Data Quality & Transformation Rules (`src/transformations.py`)

Both batch (`03_silver_transformation.py`) and streaming (`06_streaming_pipeline.py`) invoke the exact same functions in `src/transformations.py`:

| Check / Rule | Behavior | Rejection Code |
| --- | --- | --- |
| Malformed JSON payload (streaming) | Route raw message to quarantine | `MALFORMED_JSON` |
| Missing/blank `trip_id` (streaming) | Route to quarantine | `MISSING_TRIP_ID` |
| Missing pickup or drop-off timestamp | Route to quarantine | `MISSING_PICKUP_TIMESTAMP` / `MISSING_DROPOFF_TIMESTAMP` |
| Missing `PULocationID` or `DOLocationID` | Route to quarantine | `MISSING_LOCATION_ID` |
| Missing `fare_amount` | Route to quarantine | `MISSING_FARE_AMOUNT` |
| `tpep_dropoff_datetime < tpep_pickup_datetime` | Route to quarantine | `DROPOFF_BEFORE_PICKUP` |
| `trip_distance IS NULL` or `< 0` | Route to quarantine | `NEGATIVE_OR_NULL_TRIP_DISTANCE` |
| `trip_distance == 0` | **Retain** for investigation | Flagged with `is_zero_distance = True` |
| `fare_amount < 0` or `total_amount < 0` | Route to quarantine | `NEGATIVE_FARE_AMOUNT` / `NEGATIVE_TOTAL_AMOUNT` |
| `passenger_count <= 0` or `> 9` | Route to quarantine | `INVALID_PASSENGER_COUNT` |
| Location ID `<= 0` or not in `taxi_zone_lookup` | Route to quarantine | `INVALID_LOCATION_ID` |
| Duplicate records | Batch: `dropDuplicates` on core columns; Streaming: `.withWatermark()` + `dropDuplicates(["trip_id"])` | Tracked in `silver.data_quality_metrics` |

---

## 4. Databricks Free Edition & Serverless Compatibility

- **Widget Parameterization:** Catalog (`nyc_taxi`), schemas (`bronze`, `silver`, `gold`), Volume paths, checkpoint paths, and `kafka_bootstrap_servers` are parameterized via `dbutils.widgets`.
- **Trigger Mode:** `06_streaming_pipeline.py` uses `.trigger(availableNow=True)` by default so micro-batches execute cleanly on Databricks Free Edition Serverless compute and shut down automatically. Commented `.trigger(processingTime="10 seconds")` lines are provided for continuous classic-compute execution.
- **Optimization Fallbacks:** `05_spark_optimization.py` guards `.cache()` and `.rdd` calls with `try/except` blocks so the notebook runs end-to-end on both Classic Compute and Spark Connect Serverless.
