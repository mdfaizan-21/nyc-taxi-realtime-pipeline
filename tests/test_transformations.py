"""Unit tests for shared PySpark schemas, cleaning, validation, and Gold aggregations."""

from __future__ import annotations

import json
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row

from src.transformations import (
    TAXI_ZONE_SCHEMA,
    YELLOW_TAXI_JSON_SCHEMA,
    YELLOW_TAXI_RAW_SCHEMA,
    add_derived_columns,
    compute_gold_daily_revenue,
    compute_gold_hourly_trips,
    compute_gold_payment_analysis,
    compute_gold_trip_metrics,
    compute_gold_zone_analysis,
    deduplicate_batch_trips,
    enrich_with_taxi_zones,
    normalize_raw_columns,
    parse_kafka_trip_json,
    transform_silver_trips,
    validate_and_split_trips,
)


def _sample_trip_row(**overrides):
    base = {
        "VendorID": 1,
        "tpep_pickup_datetime": datetime(2024, 1, 15, 10, 0, 0),
        "tpep_dropoff_datetime": datetime(2024, 1, 15, 10, 30, 0),
        "passenger_count": 2,
        "trip_distance": 6.0,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 132,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 20.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 4.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 29.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    base.update(overrides)
    return base


def _create_zone_df(spark):
    return spark.createDataFrame(
        [
            (132, "Queens", "JFK Airport", "Airports"),
            (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
        ],
        schema=TAXI_ZONE_SCHEMA,
    )


def test_explicit_schemas_have_expected_fields() -> None:
    raw_names = [f.name for f in YELLOW_TAXI_RAW_SCHEMA.fields]
    assert "tpep_pickup_datetime" in raw_names
    assert "tpep_dropoff_datetime" in raw_names
    assert "Airport_fee" in raw_names

    json_names = [f.name for f in YELLOW_TAXI_JSON_SCHEMA.fields]
    assert "trip_id" in json_names
    assert "event_source_file" in json_names

    zone_names = [f.name for f in TAXI_ZONE_SCHEMA.fields]
    assert zone_names == ["LocationID", "Borough", "Zone", "service_zone"]


def test_normalize_raw_columns_handles_casing_and_missing_cols(spark) -> None:
    df = spark.createDataFrame(
        [Row(VendorID=1, airport_fee=1.75, fare_amount=15.0)]
    )
    normalized = normalize_raw_columns(df)
    assert normalized.schema == YELLOW_TAXI_RAW_SCHEMA
    row = normalized.collect()[0]
    assert row["Airport_fee"] == 1.75
    assert row["trip_distance"] is None


def test_validate_and_split_trips_separates_valid_zero_distance_and_rejected(spark) -> None:
    rows = [
        _sample_trip_row(),  # valid
        _sample_trip_row(trip_distance=0.0),  # valid zero-distance trip retained
        _sample_trip_row(tpep_pickup_datetime=None),  # missing pickup
        _sample_trip_row(
            tpep_pickup_datetime=datetime(2024, 1, 15, 11, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 1, 15, 10, 45, 0),
        ),  # dropoff before pickup
        _sample_trip_row(fare_amount=-10.0, total_amount=-10.0),  # negative fare/total
        _sample_trip_row(trip_distance=-1.5),  # negative distance
        _sample_trip_row(passenger_count=12),  # invalid passenger count
        _sample_trip_row(PULocationID=999),  # invalid location ID
    ]
    df = spark.createDataFrame(rows, schema=YELLOW_TAXI_RAW_SCHEMA)

    valid_df, rejected_df = validate_and_split_trips(df, valid_location_ids=[132, 236])
    valid_rows = valid_df.collect()
    rejected_rows = rejected_df.collect()

    assert len(valid_rows) == 2
    assert sorted(r["is_zero_distance"] for r in valid_rows) == [False, True]
    assert len(rejected_rows) == 6

    reasons = " | ".join(r["rejection_reason"] for r in rejected_rows)
    for expected_code in (
        "MISSING_PICKUP_TIMESTAMP",
        "DROPOFF_BEFORE_PICKUP",
        "NEGATIVE_FARE_AMOUNT",
        "NEGATIVE_OR_NULL_TRIP_DISTANCE",
        "INVALID_PASSENGER_COUNT",
        "INVALID_LOCATION_ID",
    ):
        assert expected_code in reasons


def test_validate_and_split_trips_enforces_trip_id_when_required(spark) -> None:
    df = spark.createDataFrame(
        [
            {**_sample_trip_row(), "trip_id": "abc-123"},
            {**_sample_trip_row(), "trip_id": None},
            {**_sample_trip_row(), "trip_id": "   "},
        ]
    )
    valid_df, rejected_df = validate_and_split_trips(df, require_trip_id=True)
    assert valid_df.count() == 1
    assert rejected_df.count() == 2
    assert all("MISSING_TRIP_ID" in r["rejection_reason"] for r in rejected_df.collect())


def test_deduplicate_batch_trips_removes_exact_duplicates(spark) -> None:
    row = _sample_trip_row()
    other = _sample_trip_row(PULocationID=236, fare_amount=25.0)
    df = spark.createDataFrame([row, row, other], schema=YELLOW_TAXI_RAW_SCHEMA)

    deduped = deduplicate_batch_trips(df)
    assert deduped.count() == 2


def test_add_derived_columns_and_zone_enrichment(spark) -> None:
    rows = [
        _sample_trip_row(),  # 30 mins, 6 miles -> 12.0 mph
        _sample_trip_row(trip_distance=0.0),  # zero distance -> average_speed must be None
    ]
    df = spark.createDataFrame(rows, schema=YELLOW_TAXI_RAW_SCHEMA)
    zone_df = _create_zone_df(spark)

    enriched = enrich_with_taxi_zones(add_derived_columns(df), zone_df).collect()
    enriched.sort(key=lambda r: r["trip_distance"], reverse=True)

    normal_trip, zero_trip = enriched[0], enriched[1]
    assert normal_trip["trip_duration_minutes"] == 30.0
    assert normal_trip["average_speed"] == 12.0
    assert normal_trip["pickup_hour"] == 10
    assert normal_trip["pickup_day"] == "Monday"
    assert normal_trip["pickup_month"] == "2024-01"
    assert normal_trip["total_fare"] == 29.0
    assert normal_trip["payment_type_name"] == "Credit card"
    assert normal_trip["pickup_borough"] == "Queens"
    assert normal_trip["pickup_zone"] == "JFK Airport"
    assert normal_trip["dropoff_borough"] == "Manhattan"
    assert normal_trip["dropoff_zone"] == "Upper East Side North"

    assert zero_trip["average_speed"] is None


def test_parse_kafka_trip_json_handles_valid_and_malformed_payloads(spark) -> None:
    valid_json = json.dumps(
        {
            "trip_id": "trip-001",
            "event_source_file": "yellow_tripdata_2024-01.parquet",
            "VendorID": 1,
            "tpep_pickup_datetime": "2024-01-15 10:00:00",
            "tpep_dropoff_datetime": "2024-01-15 10:20:00",
            "passenger_count": 1,
            "trip_distance": 4.2,
            "PULocationID": 132,
            "DOLocationID": 236,
            "payment_type": 2,
            "fare_amount": 18.0,
            "total_amount": 20.5,
        }
    )
    bronze_df = spark.createDataFrame(
        [
            ("taxi-trips", 0, 1, valid_json),
            ("taxi-trips", 0, 2, '{"trip_id": "broken"'),
        ],
        ["kafka_topic", "kafka_partition", "kafka_offset", "raw_json"],
    )

    parsed_df, malformed_df = parse_kafka_trip_json(bronze_df)
    assert parsed_df.count() == 1
    assert malformed_df.count() == 1
    assert malformed_df.collect()[0]["rejection_reason"] == "MALFORMED_JSON"

    parsed_row = parsed_df.collect()[0]
    assert parsed_row["trip_id"] == "trip-001"
    assert parsed_row["tpep_pickup_datetime"] == datetime(2024, 1, 15, 10, 0, 0)


def test_gold_aggregations_compute_expected_metrics(spark) -> None:
    rows = [
        _sample_trip_row(payment_type=1, fare_amount=20.0, tip_amount=4.0, total_amount=29.0),
        _sample_trip_row(payment_type=2, fare_amount=10.0, tip_amount=0.0, total_amount=14.0),
    ]
    raw_df = spark.createDataFrame(rows, schema=YELLOW_TAXI_RAW_SCHEMA)
    zone_df = _create_zone_df(spark)
    silver_df, _ = transform_silver_trips(raw_df, zone_df, valid_location_ids=[132, 236])

    daily = compute_gold_daily_revenue(silver_df).collect()[0]
    assert daily["total_trips"] == 2
    assert daily["total_revenue"] == 43.0
    assert daily["total_tips"] == 4.0

    hourly = compute_gold_hourly_trips(silver_df).collect()[0]
    assert hourly["total_trips"] == 2
    assert hourly["pickup_hour"] == 10

    zone_agg = compute_gold_zone_analysis(silver_df).collect()[0]
    assert zone_agg["pickup_zone"] == "JFK Airport"
    assert zone_agg["total_trips"] == 2

    payment_agg = compute_gold_payment_analysis(silver_df).collect()
    assert len(payment_agg) == 2

    metrics_agg = compute_gold_trip_metrics(silver_df).collect()[0]
    assert metrics_agg["pickup_month"] == "2024-01"
    assert metrics_agg["total_trips"] == 2
