"""Unit tests for the local Parquet-to-Kafka replay producer."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from producer.kafka_producer import (
    DeliveryTracker,
    KafkaException,
    _produce_payload,
    _sanitize_value,
    generate_trip_id,
    iter_parquet_records,
    parse_args,
    resolve_parquet_files,
    run_producer,
)


def _write_sample_parquet(path: Path, num_rows: int = 5) -> Path:
    """Create a small valid NYC Taxi Parquet file for testing."""
    table = pa.table(
        {
            "VendorID": pa.array([1] * num_rows, type=pa.int64()),
            "tpep_pickup_datetime": pa.array(
                [datetime(2024, 1, 1, 10, i, 0) for i in range(num_rows)],
                type=pa.timestamp("us"),
            ),
            "tpep_dropoff_datetime": pa.array(
                [datetime(2024, 1, 1, 10, i + 15, 0) for i in range(num_rows)],
                type=pa.timestamp("us"),
            ),
            "passenger_count": pa.array([1] * num_rows, type=pa.int64()),
            "trip_distance": pa.array([2.5 + i for i in range(num_rows)], type=pa.float64()),
            "PULocationID": pa.array([132 + i for i in range(num_rows)], type=pa.int64()),
            "DOLocationID": pa.array([236] * num_rows, type=pa.int64()),
            "payment_type": pa.array([1] * num_rows, type=pa.int64()),
            "fare_amount": pa.array([12.0 + i for i in range(num_rows)], type=pa.float64()),
            "total_amount": pa.array([16.5 + i for i in range(num_rows)], type=pa.float64()),
        }
    )
    pq.write_table(table, path)
    return path


def test_sanitize_value_handles_nan_inf_and_dates() -> None:
    assert _sanitize_value(None) is None
    assert _sanitize_value(float("nan")) is None
    assert _sanitize_value(float("inf")) is None
    assert _sanitize_value(float("-inf")) is None
    assert _sanitize_value(datetime(2024, 1, 15, 8, 5, 9)) == "2024-01-15 08:05:09"
    assert _sanitize_value(date(2024, 1, 15)) == "2024-01-15"
    assert _sanitize_value(42.5) == 42.5


def test_generate_trip_id_is_deterministic_by_default() -> None:
    rec = {
        "VendorID": 1,
        "tpep_pickup_datetime": "2024-01-01 10:00:00",
        "tpep_dropoff_datetime": "2024-01-01 10:15:00",
        "PULocationID": 132,
        "DOLocationID": 236,
        "total_amount": 18.5,
    }
    id_a = generate_trip_id(rec, "yellow_tripdata_2024-01.parquet", 0, random_ids=False)
    id_b = generate_trip_id(rec, "yellow_tripdata_2024-01.parquet", 0, random_ids=False)
    id_diff_row = generate_trip_id(rec, "yellow_tripdata_2024-01.parquet", 1, random_ids=False)

    assert id_a == id_b
    assert id_a != id_diff_row

    rand_a = generate_trip_id(rec, "yellow_tripdata_2024-01.parquet", 0, random_ids=True)
    rand_b = generate_trip_id(rec, "yellow_tripdata_2024-01.parquet", 0, random_ids=True)
    assert rand_a != rand_b


def test_resolve_parquet_files(tmp_path: Path) -> None:
    f1 = _write_sample_parquet(tmp_path / "b.parquet", 2)
    f2 = _write_sample_parquet(tmp_path / "a.parquet", 2)

    assert resolve_parquet_files(f1) == [f1]
    assert resolve_parquet_files(tmp_path) == [f2, f1]

    with pytest.raises(FileNotFoundError):
        resolve_parquet_files(tmp_path / "missing.parquet")


def test_iter_parquet_records_respects_offset_and_max_records(tmp_path: Path) -> None:
    parquet_file = _write_sample_parquet(tmp_path / "sample.parquet", num_rows=6)
    records = list(
        iter_parquet_records(
            [parquet_file],
            start_offset=2,
            max_records=3,
            read_batch_size=2,
        )
    )

    assert len(records) == 3
    first_key, first_event = records[0]
    assert first_key == "134"
    assert first_event["PULocationID"] == 134
    assert first_event["event_source_file"] == "sample.parquet"
    assert "trip_id" in first_event and len(first_event["trip_id"]) == 36
    # Verify strict JSON serialization succeeds
    serialized = json.dumps(first_event, allow_nan=False)
    assert '"PULocationID": 134' in serialized


def test_delivery_tracker_and_buffer_retry() -> None:
    class FakeMsg:
        def topic(self) -> str:
            return "taxi-trips"

        def partition(self) -> int:
            return 1

        def offset(self) -> int:
            return 99

    class FakeProducer:
        def __init__(self, fail_first_n: int = 1) -> None:
            self.fail_first_n = fail_first_n
            self.calls = 0

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery) -> None:
            self.calls += 1
            if self.calls <= self.fail_first_n:
                raise BufferError("Queue full")
            on_delivery(None, FakeMsg())

        def poll(self, _timeout: float) -> int:
            return 0

    tracker = DeliveryTracker()
    producer = FakeProducer(fail_first_n=1)
    _produce_payload(producer, "taxi-trips", "132", b"{}", tracker, max_buffer_retries=3)
    assert tracker.delivered == 1
    assert tracker.failed == 0

    tracker.on_delivery("Broker down", None)
    assert tracker.failed == 1

    always_full = FakeProducer(fail_first_n=10)
    with pytest.raises(KafkaException):
        _produce_payload(always_full, "taxi-trips", "132", b"{}", tracker, max_buffer_retries=2)


def test_run_producer_dry_run(tmp_path: Path) -> None:
    parquet_file = _write_sample_parquet(tmp_path / "dry.parquet", num_rows=4)
    args = parse_args(["--parquet-path", str(parquet_file), "--max-records", "2", "--dry-run"])
    assert run_producer(args) == 0
