-- =============================================================================
-- NYC Taxi Trip Data Engineering Project - Databricks SQL Dashboard Queries
-- =============================================================================
-- Adjust the catalog below if you deployed to a custom Unity Catalog name.
USE CATALOG nyc_taxi;

-- =============================================================================
-- DASHBOARD 1: OVERALL PERFORMANCE
-- Metrics: Total trips, total revenue, average fare, average trip duration,
--          total distance, and monthly KPI progression.
-- =============================================================================

-- 1A. Executive KPI Summary
SELECT
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(SUM(avg_fare_amount * total_trips) / SUM(total_trips), 2) AS avg_fare_amount,
    ROUND(SUM(avg_duration_minutes * total_trips) / SUM(total_trips), 2) AS avg_trip_duration_minutes,
    ROUND(SUM(avg_distance * total_trips), 2) AS total_distance_miles,
    ROUND(SUM(avg_speed_mph * total_trips) / SUM(total_trips), 2) AS avg_speed_mph
FROM gold.gold_trip_metrics;

-- 1B. Monthly Performance Comparison (Jan - Mar 2024)
SELECT
    pickup_month,
    total_trips,
    total_revenue,
    avg_fare_amount,
    avg_total_amount,
    avg_duration_minutes,
    avg_distance,
    avg_speed_mph,
    zero_distance_trips
FROM gold.gold_trip_metrics
ORDER BY pickup_month;


-- =============================================================================
-- DASHBOARD 2: TIME-BASED ANALYSIS
-- Metrics: Trips by hour, revenue by weekday, monthly trends, peak demand.
-- =============================================================================

-- 2A. Trips & Revenue by Pickup Hour
SELECT
    pickup_hour,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(AVG(avg_duration_minutes), 2) AS avg_duration_minutes,
    ROUND(AVG(avg_speed_mph), 2) AS avg_speed_mph
FROM gold.gold_hourly_trips
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- 2B. Revenue & Trip Volume by Weekday
SELECT
    pickup_day,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(SUM(total_tips), 2) AS total_tips,
    ROUND(AVG(avg_fare_per_trip), 2) AS avg_fare_per_trip
FROM gold.gold_daily_revenue
GROUP BY pickup_day
ORDER BY total_revenue DESC;

-- 2C. Daily Revenue Trend
SELECT
    pickup_date,
    pickup_day,
    total_trips,
    total_revenue,
    total_fare,
    total_tips,
    total_tolls
FROM gold.gold_daily_revenue
ORDER BY pickup_date;

-- 2D. Peak Taxi Demand Periods (Top Day-Hour Windows)
SELECT
    pickup_day,
    pickup_hour,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    RANK() OVER (ORDER BY SUM(total_trips) DESC) AS demand_rank
FROM gold.gold_hourly_trips
GROUP BY pickup_day, pickup_hour
ORDER BY demand_rank
LIMIT 20;


-- =============================================================================
-- DASHBOARD 3: LOCATION ANALYSIS
-- Metrics: Top pickup zones, top drop-off zones, borough-wise distribution,
--          and revenue by pickup location.
-- =============================================================================

-- 3A. Top 15 Pickup Zones by Revenue & Trip Volume
WITH pickup_summary AS (
    SELECT
        PULocationID,
        COALESCE(pickup_borough, 'Unknown') AS pickup_borough,
        COALESCE(pickup_zone, 'Unknown') AS pickup_zone,
        SUM(total_trips) AS total_trips,
        ROUND(SUM(total_revenue), 2) AS total_revenue,
        ROUND(SUM(avg_fare * total_trips) / SUM(total_trips), 2) AS weighted_avg_fare
    FROM gold.gold_zone_analysis
    GROUP BY PULocationID, COALESCE(pickup_borough, 'Unknown'), COALESCE(pickup_zone, 'Unknown')
)
SELECT
    PULocationID,
    pickup_borough,
    pickup_zone,
    total_trips,
    total_revenue,
    weighted_avg_fare,
    RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank
FROM pickup_summary
ORDER BY revenue_rank
LIMIT 15;

-- 3B. Top 15 Drop-off Zones by Trip Volume
SELECT
    DOLocationID,
    COALESCE(dropoff_borough, 'Unknown') AS dropoff_borough,
    COALESCE(dropoff_zone, 'Unknown') AS dropoff_zone,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM gold.gold_zone_analysis
GROUP BY DOLocationID, COALESCE(dropoff_borough, 'Unknown'), COALESCE(dropoff_zone, 'Unknown')
ORDER BY total_trips DESC
LIMIT 15;

-- 3C. Borough-Wise Trip & Revenue Distribution
SELECT
    COALESCE(pickup_borough, 'Unknown') AS pickup_borough,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_trips) * 100.0 / SUM(SUM(total_trips)) OVER (), 2) AS trip_share_pct,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM gold.gold_zone_analysis
GROUP BY COALESCE(pickup_borough, 'Unknown')
ORDER BY total_trips DESC;

-- 3D. Top 15 Origin-Destination Corridors
SELECT
    pickup_borough,
    pickup_zone,
    dropoff_borough,
    dropoff_zone,
    total_trips,
    total_revenue,
    avg_fare,
    avg_distance
FROM gold.gold_zone_analysis
ORDER BY total_trips DESC
LIMIT 15;


-- =============================================================================
-- DASHBOARD 4: PAYMENT ANALYSIS
-- Metrics: Payment method distribution, average tips, revenue by payment type.
-- =============================================================================

-- 4A. Payment Method Distribution & Tipping Metrics
SELECT
    payment_type,
    payment_type_name,
    total_trips,
    ROUND(total_trips * 100.0 / SUM(total_trips) OVER (), 2) AS trip_share_pct,
    total_revenue,
    ROUND(total_revenue * 100.0 / SUM(total_revenue) OVER (), 2) AS revenue_share_pct,
    total_tips,
    avg_tip_amount,
    avg_total_amount
FROM gold.gold_payment_analysis
ORDER BY total_trips DESC;


-- =============================================================================
-- DASHBOARD 5: STREAMING MONITORING
-- Metrics: Incoming event count, processing throughput, streaming run status,
--          rejected events, and latest processed event time.
-- =============================================================================

-- 5A. Live Streaming Pipeline Health & Latest Processed Event Time
SELECT
    (SELECT COUNT(*) FROM bronze.yellow_taxi_trips_stream) AS bronze_incoming_events,
    (SELECT COUNT(*) FROM silver.yellow_taxi_trips_stream) AS silver_valid_events,
    (SELECT COUNT(*) FROM silver.quarantined_trips_stream) AS quarantined_events,
    (SELECT MAX(tpep_pickup_datetime) FROM silver.yellow_taxi_trips_stream) AS latest_event_pickup_time,
    (SELECT MAX(ingestion_timestamp) FROM bronze.yellow_taxi_trips_stream) AS latest_ingestion_time;

-- 5B. Streaming Micro-Batch Run History & Throughput
SELECT
    batch_id,
    recorded_at,
    total_received,
    valid_records,
    rejected_records,
    duplicate_records,
    null_pickup_or_dropoff,
    processing_duration_seconds,
    ROUND(
        CASE
            WHEN processing_duration_seconds > 0 THEN total_received / processing_duration_seconds
            ELSE NULL
        END,
        2
    ) AS records_per_second
FROM silver.data_quality_metrics
WHERE pipeline_name = 'streaming_kafka_medallion'
ORDER BY recorded_at DESC
LIMIT 25;

-- 5C. Streaming Quarantined / Dead-Letter Breakdown
SELECT
    rejection_reason,
    COUNT(*) AS rejected_count,
    MAX(quarantined_timestamp) AS latest_quarantined_at
FROM silver.quarantined_trips_stream
GROUP BY rejection_reason
ORDER BY rejected_count DESC;

-- 5D. Gold Streaming Hourly Window Metrics
SELECT
    window_start,
    window_end,
    pickup_borough,
    total_trips,
    total_revenue,
    avg_fare,
    avg_trip_duration_minutes,
    avg_distance
FROM gold.gold_streaming_hourly_metrics
ORDER BY window_start DESC, total_trips DESC;

-- 5E. Gold Streaming Top Pickup Zones (Incremental Delta MERGE Output)
SELECT
    PULocationID,
    pickup_borough,
    pickup_zone,
    total_trips,
    total_revenue,
    avg_fare,
    avg_trip_duration_minutes,
    last_event_timestamp,
    updated_at
FROM gold.gold_streaming_zone_metrics
ORDER BY total_trips DESC
LIMIT 20;
