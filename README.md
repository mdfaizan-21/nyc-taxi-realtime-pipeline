# NYC Taxi Trip Data Engineering Project

End-to-end **Batch** and **Simulated Real-Time Streaming** Data Engineering pipeline built with **PySpark**, **Databricks**, **Delta Lake**, **Apache Kafka (Local Docker)**, and a **TCP Tunnel (ngrok / Pinggy)** following the Medallion Architecture (`Bronze -> Silver -> Gold`).

## Repository Structure

```text
├── data/                              # Downloaded NYC TLC Parquet files & taxi_zone_lookup.csv (gitignored)
├── docker/
│   ├── .env.example                   # Template for KAFKA_TUNNEL_ADDRESS
│   ├── create_topic.ps1               # Windows PowerShell helper for creating `taxi-trips` (3 partitions)
│   ├── create_topic.sh                # Linux/macOS helper for creating `taxi-trips` (3 partitions)
│   └── docker-compose.yml             # Single-node KRaft Kafka with INTERNAL (9092) & EXTERNAL (9093) listeners
├── documentation/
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
