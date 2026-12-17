# NYC Taxi Trip Data Engineering Project

End-to-end **Batch** and **Simulated Real-Time Streaming** Data Engineering pipeline built with **PySpark**, **Databricks**, **Delta Lake**, **Apache Kafka (Local Docker)**, and a **TCP Tunnel (ngrok / Pinggy)** following the Medallion Architecture (`Bronze -> Silver -> Gold`).

---

## Project Overview

This project turns raw **NYC Taxi & Limousine Commission (TLC) Yellow Taxi** trip records (January–March 2024) and **Taxi Zone Lookup** data into clean, enriched, analytics-ready Delta Lake tables and Databricks SQL dashboards. Rather than maintaining separate business logic for batch and streaming, both pipelines invoke the same shared PySpark validation, quarantine, deduplication, and enrichment engine in [`src/transformations.py`](src/transformations.py).

### Key Capabilities
- **Dual-Mode Medallion Lakehouse (`Bronze -> Silver -> Gold`):** Processes historical monthly Parquet files in batch while simultaneously supporting live JSON event replay through Kafka Structured Streaming.
- **Quarantine-First Data Quality:** Invalid records (missing timestamps/locations, drop-off before pickup, negative fares/distances, invalid passenger counts, unknown `LocationID`s, and malformed Kafka JSON) are never silently dropped—they are routed to dedicated quarantine Delta tables with explicit `rejection_reason` codes and summarized in `silver.data_quality_metrics`. Zero-distance trips (`trip_distance == 0`) are preserved and flagged (`is_zero_distance = True`) for downstream investigation.
- **Zero-Cost Hybrid Streaming Architecture:** Runs a single-node KRaft Apache Kafka broker locally in Docker and exposes it securely to cloud Databricks via an ephemeral TCP tunnel (`ngrok` or `Pinggy`), eliminating paid managed Kafka cluster costs.
- **Databricks Free Edition & Serverless Compatibility:** Uses widget parameterization (`dbutils.widgets`), `.trigger(availableNow=True)` for Serverless streaming execution, and `try/except` fallbacks around `.cache()` and `.rdd` operations.

---

## Architecture & Animated Walkthrough

### 1. Batch Medallion Pipeline (`Bronze -> Silver -> Gold`)

![Batch Medallion Pipeline Animation](documentation/assets/medallion_pipeline.gif)

1. **Data Exploration (`notebooks/01_data_exploration.py`):** Loads monthly Yellow Taxi Parquet files (`2024-01` to `2024-03`) and `taxi_zone_lookup.csv`, resolves case-variant schemas (`airport_fee` vs `Airport_fee`), computes descriptive statistics, and profiles anomalies before ingestion.
2. **Bronze Layer (`notebooks/02_bronze_ingestion.py`):** Creates the `nyc_taxi` Unity Catalog namespace (`bronze`, `silver`, `gold`), aligns raw records to explicit `StructType` schemas (`YELLOW_TAXI_RAW_SCHEMA`, `TAXI_ZONE_SCHEMA`), and writes immutable Delta tables (`bronze.yellow_taxi_trips`, `bronze.taxi_zone_lookup`) tagged with `ingestion_timestamp`, `source_file`, `ingestion_date`, and `batch_id`.
3. **Silver Layer (`notebooks/03_silver_transformation.py`):** Cleans and deduplicates exact trip records (`BATCH_DEDUP_COLUMNS`), derives analytical attributes (`trip_duration_minutes`, `pickup_date`, `pickup_hour`, `pickup_day`, `pickup_month`, `total_fare`, `payment_type_name`, `average_speed`), enriches pickup/drop-off boroughs and zones using **broadcast hash joins** (`F.broadcast(zone_df)`), and partitions `silver.yellow_taxi_trips` by `pickup_month`.
4. **Gold Layer & Spark SQL (`notebooks/04_gold_analytics.py`):** Materializes five business-ready Gold Delta tables and runs Spark SQL queries using window functions (`RANK()`, `DENSE_RANK()`, `ROW_NUMBER()`):
   - `gold.gold_daily_revenue` — daily trips, revenue, fares, tips, tolls, and average fare/total per trip
   - `gold.gold_hourly_trips` — hourly trip volume, revenue, duration, distance, and speed trends
   - `gold.gold_zone_analysis` — pickup/drop-off zone pair demand, revenue, and distance metrics
   - `gold.gold_payment_analysis` — payment type distribution, revenue, and tipping behavior
   - `gold.gold_trip_metrics` — monthly duration, distance, speed, and zero-distance KPIs

---

### 2. Shared Data Quality & Quarantine Gate

![Data Quality and Quarantine Gate Animation](documentation/assets/data_quality_gate.gif)

Both `03_silver_transformation.py` and `06_streaming_pipeline.py` share `validate_and_split_trips()` in `src/transformations.py`, ensuring identical rule enforcement across batch and streaming:

| Rule / Check | Handling | Rejection / Flag |
| :--- | :--- | :--- |
| Malformed JSON payload (streaming) | Routed to quarantine | `MALFORMED_JSON` |
| Missing/blank `trip_id` (streaming) | Routed to quarantine | `MISSING_TRIP_ID` |
| Missing pickup/drop-off timestamp, location ID, or fare | Routed to quarantine | `MISSING_*` codes |
| `tpep_dropoff_datetime < tpep_pickup_datetime` | Routed to quarantine | `DROPOFF_BEFORE_PICKUP` |
| `trip_distance IS NULL` or `< 0` | Routed to quarantine | `NEGATIVE_OR_NULL_TRIP_DISTANCE` |
| `trip_distance == 0` | **Retained** in Silver | Flagged `is_zero_distance = True` |
| `fare_amount < 0` or `total_amount < 0` | Routed to quarantine | `NEGATIVE_FARE_AMOUNT` / `NEGATIVE_TOTAL_AMOUNT` |
| `passenger_count <= 0` or `> 9` | Routed to quarantine | `INVALID_PASSENGER_COUNT` |
| Location ID `<= 0` or absent from `taxi_zone_lookup` | Routed to quarantine | `INVALID_LOCATION_ID` |

---

### 3. Simulated Real-Time Streaming Pipeline (Local Kafka -> TCP Tunnel -> Databricks)

![Simulated Real-Time Streaming Pipeline Animation](documentation/assets/streaming_pipeline.gif)

1. **Replay Producer (`producer/kafka_producer.py`):** Reads historical TLC Parquet rows and emits JSON events in configurable micro-batches to `localhost:9092` with deterministic `UUIDv5` `trip_id` keys (plus an optional `--inject-test-anomalies` flag to test malformed JSON, negative fares, bad timestamps, and duplicate keys).
2. **Dual-Listener Docker Kafka (`docker/docker-compose.yml`):** Runs `confluentinc/cp-kafka:7.6.1` in single-node KRaft mode with an `INTERNAL` listener (`localhost:9092`) for the local producer and an `EXTERNAL` listener (`${KAFKA_TUNNEL_ADDRESS:-localhost:9093}`) for cloud Databricks.
3. **Structured Streaming (`notebooks/06_streaming_pipeline.py`):** Consumes `taxi-trips` over the TCP tunnel, lands raw payloads in `bronze.yellow_taxi_trips_stream`, parses JSON via `parse_kafka_trip_json()`, applies a **10-minute event-time watermark** + stateful `dropDuplicates(["trip_id"])`, routes valid vs. quarantined events (`silver.yellow_taxi_trips_stream`, `silver.quarantined_trips_stream`), and updates `gold.gold_streaming_hourly_metrics` (1-hour tumbling windows) and `gold.gold_streaming_zone_metrics` (incremental `foreachBatch` Delta `MERGE`).

---

### 4. Spark Optimization & Execution Lifecycle (`notebooks/05_spark_optimization.py`)
- **Partitioning Strategy:** Partitions Silver Delta data by low-cardinality `pickup_month` (avoiding the small-files problem from high-cardinality `pickup_date`) and inspects Delta layout with `DESCRIBE DETAIL`.
- **Caching & Join Optimization:** Benchmarks DataFrame `.cache()`/`.unpersist()` reuse and contrasts physical execution plans (`df.explain(True)`) between standard shuffle/sort-merge joins (`.hint("merge")`) and broadcast hash joins (`F.broadcast(zone_df)`).
- **Multi-API Coverage:** Demonstrates the **DataFrame API**, **Spark SQL**, and low-level **RDD transformations** (`map`, `reduceByKey`) with safe Serverless/Spark Connect exception handling.

---

### Technology Stack

| Layer / Component | Technology |
| :--- | :--- |
| Compute & Processing | PySpark (`>=3.5.0`), Databricks (Unity Catalog, Serverless & Classic) |
| Storage Format | Delta Lake (ACID transactions, `MERGE`, schema enforcement, partitioning) |
| Streaming & Messaging | Apache Kafka (`confluentinc/cp-kafka:7.6.1`, KRaft), `confluent-kafka` Python producer |
| Local-to-Cloud Bridge | TCP Tunnel (`ngrok` / `Pinggy`) |
| Analytics & BI | Spark SQL (window functions) & Databricks SQL Dashboards |
| Testing | `pytest`, `pyarrow`, local `SparkSession` unit suite |

---

## Repository Structure

```text
├── data/                              # Downloaded NYC TLC Parquet files & taxi_zone_lookup.csv (gitignored)
├── docker/
│   ├── .env.example                   # Template for KAFKA_TUNNEL_ADDRESS
│   ├── create_topic.ps1               # Windows PowerShell helper for creating `taxi-trips` (3 partitions)
│   ├── create_topic.sh                # Linux/macOS helper for creating `taxi-trips` (3 partitions)
│   └── docker-compose.yml             # Single-node KRaft Kafka with INTERNAL (9092) & EXTERNAL (9093) listeners
├── documentation/
│   ├── assets/                        # Animated architecture diagrams embedded in README
│   ├── dashboard_queries.sql          # Databricks SQL queries for all 5 dashboards
│   └── project_documentation.md       # Detailed architecture, DQ rules & operational reference
├── notebooks/
│   ├── 01_data_exploration.py         # Monthly schema inspection, summary stats & DQ profiling
│   ├── 02_bronze_ingestion.py         # Raw Parquet + Zone CSV -> Bronze Delta with ingestion metadata
│   ├── 03_silver_transformation.py    # Cleaning, quarantine routing, deduplication & zone enrichment
│   ├── 04_gold_analytics.py           # 5 Gold Delta tables + Spark SQL window/business queries
│   ├── 05_spark_optimization.py       # Partitioning, caching, broadcast joins, explain plans & APIs
│   └── 06_streaming_pipeline.py       # Kafka Structured Streaming -> Bronze -> Silver -> Gold
├── producer/
│   └── kafka_producer.py              # Controlled Parquet-to-Kafka JSON replay producer
├── src/
│   ├── __init__.py
│   └── transformations.py             # Shared schemas, DQ validation, quarantine & Gold aggregation logic
├── tests/
│   ├── conftest.py
│   ├── test_producer.py
│   └── test_transformations.py
├── requirements.txt
└── README.md
```

---

## Step 1: Download the NYC TLC Dataset

Download the following files from the official [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page and place them in `data/` locally (and upload them to your Databricks Unity Catalog Volume, e.g., `/Volumes/nyc_taxi/bronze/raw_files/`):

- `yellow_tripdata_2024-01.parquet`
- `yellow_tripdata_2024-02.parquet`
- `yellow_tripdata_2024-03.parquet`
- `taxi_zone_lookup.csv`

---

## Step 2: Set Up Local Python Environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Verify the producer can read your local Parquet files without connecting to Kafka:

```powershell
python producer/kafka_producer.py --parquet-path data --max-records 10 --dry-run
```

---

## Step 3: Run the Batch Medallion Pipeline in Databricks

1. Import this repository into **Databricks Repos / Git Folders** (or upload `src/` and `notebooks/` to Databricks Workspace Files).
2. Ensure your raw dataset files are uploaded to `/Volumes/nyc_taxi/bronze/raw_files` (or update the `raw_data_path` widget).
3. Run the notebooks in order:
   1. `notebooks/01_data_exploration.py` — Inspect schemas across Jan–Mar 2024 and profile anomalies.
   2. `notebooks/02_bronze_ingestion.py` — Create `nyc_taxi` schemas (`bronze`, `silver`, `gold`) and load raw Bronze Delta tables.
   3. `notebooks/03_silver_transformation.py` — Clean, deduplicate, enrich with broadcast zone joins, separate quarantined rows (`silver.quarantined_trips`), and record metrics (`silver.data_quality_metrics`).
   4. `notebooks/04_gold_analytics.py` — Build the 5 Gold tables (`gold_daily_revenue`, `gold_hourly_trips`, `gold_zone_analysis`, `gold_payment_analysis`, `gold_trip_metrics`) and run Spark SQL analytical queries.
   5. `notebooks/05_spark_optimization.py` — Inspect Delta partitioning, caching, broadcast hash join plans, and Spark APIs.

---

## Step 4: Start Local Docker Kafka & TCP Tunnel

### 4.1 Start a TCP Tunnel (ngrok or Pinggy)

Open a terminal and expose local port `9093`:

```powershell
# Option A: ngrok
ngrok tcp 9093

# Option B: Pinggy
ssh -p 443 -R0:localhost:9093 tcp@a.pinggy.io
```

Note the generated public endpoint (for example, `0.tcp.in.ngrok.io:14321`).

### 4.2 Configure & Start Docker Kafka

```powershell
Copy-Item docker\.env.example docker\.env
# Edit docker\.env and set: KAFKA_TUNNEL_ADDRESS=0.tcp.in.ngrok.io:14321

docker compose -f docker/docker-compose.yml --env-file docker/.env up -d
```

Wait until the container reports healthy (`docker ps`), then create the 3-partition `taxi-trips` topic:

```powershell
.\docker\create_topic.ps1
# Linux/macOS: bash docker/create_topic.sh
```

> **Important:** Whenever you restart a free TCP tunnel, the public port changes. Update `KAFKA_TUNNEL_ADDRESS` in `docker/.env` and re-run `docker compose -f docker/docker-compose.yml --env-file docker/.env up -d`.

---

## Step 5: Replay Taxi Events & Run Streaming Pipeline

### 5.1 Replay Events from Local Producer (`localhost:9092`)

```powershell
# Replay 500 records in micro-batches of 50 with a 1-second delay
python producer/kafka_producer.py `
  --parquet-path data/yellow_tripdata_2024-01.parquet `
  --max-records 500 `
  --batch-size 50 `
  --delay-seconds 1.0

# Optional: include 4 controlled anomalies (malformed JSON, negative fare, bad timestamp, duplicate trip_id)
python producer/kafka_producer.py `
  --parquet-path data/yellow_tripdata_2024-01.parquet `
  --max-records 100 `
  --inject-test-anomalies
```

### 5.2 Run `notebooks/06_streaming_pipeline.py` in Databricks

Set the notebook widgets:
- `kafka_bootstrap_servers`: `<your-tunnel-host>:<port>` (e.g., `0.tcp.in.ngrok.io:14321`)
- `kafka_topic`: `taxi-trips`
- `checkpoint_base_path`: `/Volumes/nyc_taxi/bronze/checkpoints/streaming`
- `starting_offsets`: `earliest` (recommended for initial `.trigger(availableNow=True)` run)

Run all cells in `06_streaming_pipeline.py`. It consumes from Kafka over the tunnel, stores raw events in `bronze.yellow_taxi_trips_stream`, cleans/deduplicates/quarantines into `silver.yellow_taxi_trips_stream` & `silver.quarantined_trips_stream`, and updates `gold.gold_streaming_hourly_metrics` + `gold.gold_streaming_zone_metrics`.

---

## Step 6: Databricks SQL Dashboards

Open **Databricks SQL Editor**, copy the queries from [documentation/dashboard_queries.sql](documentation/dashboard_queries.sql), and attach visualizations to build the 5 dashboards:
1. Overall Performance
2. Time-Based Analysis
3. Location Analysis
4. Payment Analysis
5. Streaming Monitoring

---

## Step 7: Run Unit Tests

```powershell
pytest -v
```

> Note: `tests/test_producer.py` runs with `pyarrow` + `pytest`, while `tests/test_transformations.py` runs full local Spark tests when `pyspark` and a compatible JVM (Java 8/11/17 for Spark 3.5) are installed.
