"""Local Kafka producer that replays NYC Yellow Taxi Parquet records as JSON events.

Reads bounded batches from historical Parquet files using PyArrow, assigns a
deterministic `trip_id` (or random UUID4 when requested), serializes records to
strict JSON, and publishes incrementally to the local Docker Kafka broker
(`localhost:9092`, PLAINTEXT) with delivery callbacks and graceful shutdown.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import signal
import sys
import time
import uuid
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterator

import pyarrow.parquet as pq

try:
    from confluent_kafka import KafkaException, Producer
except ImportError:  # pragma: no cover - allows dry-run and unit tests without librdkafka
    Producer = Any  # type: ignore[misc, assignment]

    class KafkaException(RuntimeError):
        """Fallback KafkaException when confluent_kafka is not installed."""

logger = logging.getLogger("nyc_taxi_producer")

# Fixed namespace UUID for deterministic trip_id generation across replays
_TRIP_ID_NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")

_SHUTDOWN_REQUESTED = False


def _handle_shutdown_signal(signum: int, _frame: Any) -> None:
    """Flag graceful shutdown on SIGINT or SIGTERM."""
    global _SHUTDOWN_REQUESTED
    logger.warning("Shutdown signal (%s) received; finishing current batch...", signum)
    _SHUTDOWN_REQUESTED = True


def _sanitize_value(value: Any) -> Any:
    """Convert PyArrow/datetime/float values into strict JSON-safe Python primitives."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return value
    if hasattr(value, "item"):
        # Convert numpy/pyarrow scalar wrappers to native Python types
        return _sanitize_value(value.item())
    return value


def generate_trip_id(
    record: dict[str, Any],
    source_file: str,
    row_index: int,
    random_ids: bool = False,
) -> str:
    """Generate a unique trip_id for an event.

    By default generates a deterministic UUIDv5 from the source file, row index,
    and core trip attributes so replays are idempotent. Pass `random_ids=True`
    to generate a fresh UUIDv4 per event.
    """
    if random_ids:
        return str(uuid.uuid4())

    fingerprint = "|".join(
        str(record.get(field, ""))
        for field in (
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "total_amount",
        )
    )
    seed = f"{source_file}:{row_index}:{fingerprint}"
    return str(uuid.uuid5(_TRIP_ID_NAMESPACE, seed))


def resolve_parquet_files(parquet_path: Path) -> list[Path]:
    """Return a sorted list of Parquet files from a file or directory path."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {parquet_path}")
    if parquet_path.is_file():
        return [parquet_path]
    files = sorted(parquet_path.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No .parquet files found in directory: {parquet_path}")
    return files


def iter_parquet_records(
    files: list[Path],
    start_offset: int = 0,
    max_records: int = 1000,
    read_batch_size: int = 1024,
    random_ids: bool = False,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield `(message_key, event_dict)` tuples from Parquet files with bounded replay."""
    global_row_index = 0
    emitted = 0

    for file_path in files:
        parquet_file = pq.ParquetFile(file_path)
        for arrow_batch in parquet_file.iter_batches(batch_size=read_batch_size):
            rows = arrow_batch.to_pylist()
            for raw_row in rows:
                if _SHUTDOWN_REQUESTED:
                    return
                if global_row_index < start_offset:
                    global_row_index += 1
                    continue
                if max_records > 0 and emitted >= max_records:
                    return

                sanitized = {k: _sanitize_value(v) for k, v in raw_row.items()}
                sanitized["trip_id"] = generate_trip_id(
                    sanitized,
                    source_file=file_path.name,
                    row_index=global_row_index,
                    random_ids=random_ids,
                )
                sanitized["event_source_file"] = file_path.name

                pu_location = sanitized.get("PULocationID")
                message_key = (
                    str(pu_location) if pu_location is not None else sanitized["trip_id"]
                )

                yield message_key, sanitized
                global_row_index += 1
                emitted += 1


class DeliveryTracker:
    """Tracks Kafka delivery callback outcomes."""

    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0

    def on_delivery(self, err: Any, msg: Any) -> None:
        """Confluent Kafka delivery report callback."""
        if err is not None:
            self.failed += 1
            logger.error("Delivery failed for message: %s", err)
            return

        self.delivered += 1
        if self.delivered % 100 == 0:
            logger.info(
                "Delivered %d messages (latest: topic=%s partition=%d offset=%d)",
                self.delivered,
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )


def _produce_payload(
    producer: Producer,
    topic: str,
    key: str,
    payload_bytes: bytes,
    tracker: DeliveryTracker,
    max_buffer_retries: int = 10,
) -> None:
    """Publish a single serialized payload to Kafka with backpressure handling."""
    for attempt in range(max_buffer_retries):
        try:
            producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=payload_bytes,
                on_delivery=tracker.on_delivery,
            )
            producer.poll(0)
            return
        except BufferError:
            logger.warning(
                "Local producer queue full (attempt %d/%d); polling...",
                attempt + 1,
                max_buffer_retries,
            )
            producer.poll(0.5)
    raise KafkaException("Producer queue remained full after retries.")


def _emit_test_anomalies(
    producer: Producer,
    topic: str,
    sample_event: dict[str, Any],
    tracker: DeliveryTracker,
) -> int:
    """Emit controlled anomaly payloads to exercise downstream quarantine/dedup logic."""
    anomalies: list[tuple[str, bytes]] = [
        # 1. Malformed JSON for dead-letter testing
        ("malformed-json", b'{"trip_id": "bad-json", "fare_amount": '),
        # 2. Negative fare amount
        (
            "bad-fare",
            json.dumps(
                {**sample_event, "trip_id": f"{sample_event['trip_id']}-neg-fare", "fare_amount": -25.0},
                allow_nan=False,
            ).encode("utf-8"),
        ),
        # 3. Drop-off before pickup
        (
            "bad-chronology",
            json.dumps(
                {
                    **sample_event,
                    "trip_id": f"{sample_event['trip_id']}-bad-time",
                    "tpep_pickup_datetime": "2024-01-15 12:30:00",
                    "tpep_dropoff_datetime": "2024-01-15 12:10:00",
                },
                allow_nan=False,
            ).encode("utf-8"),
        ),
        # 4. Exact duplicate of sample_event for trip_id deduplication testing
        (
            "duplicate-trip",
            json.dumps(sample_event, allow_nan=False).encode("utf-8"),
        ),
    ]

    for key, payload in anomalies:
        _produce_payload(producer, topic, key, payload, tracker)
    logger.info("Injected %d test anomaly events into topic '%s'.", len(anomalies), topic)
    return len(anomalies)


def build_producer(bootstrap_servers: str) -> Producer:
    """Create a configured Confluent Kafka Producer for local PLAINTEXT broker."""
    try:
        from confluent_kafka import Producer as ConfluentProducer
    except ImportError as exc:  # pragma: no cover
        raise ImportError(
            "confluent-kafka is required to publish to Kafka. Install via `pip install -r requirements.txt`."
        ) from exc

    config = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "nyc-taxi-local-producer",
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "retry.backoff.ms": 250,
        "linger.ms": 20,
        "compression.type": "snappy",
    }
    return ConfluentProducer(config)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the NYC Taxi Kafka producer."""
    default_data_path = Path(__file__).resolve().parent.parent / "data"
    parser = argparse.ArgumentParser(
        description="Replay NYC Yellow Taxi Parquet records into local Apache Kafka."
    )
    parser.add_argument(
        "--parquet-path",
        type=Path,
        default=Path(os.getenv("PARQUET_PATH", str(default_data_path))),
        help="Path to a .parquet file or directory containing .parquet files (default: data/).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers for local producer (default: localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "taxi-trips"),
        help="Target Kafka topic (default: taxi-trips).",
    )
    parser.add_argument(
        "--max-records",
        type=int,
        default=1000,
        help="Maximum number of records to replay; 0 for all records (default: 1000).",
    )
    parser.add_argument(
        "--start-offset",
        type=int,
        default=0,
        help="Number of initial Parquet rows to skip before publishing (default: 0).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=50,
        help="Number of records per micro-batch before pausing (default: 50).",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=1.0,
        help="Seconds to wait between micro-batches (default: 1.0).",
    )
    parser.add_argument(
        "--record-delay-seconds",
        type=float,
        default=0.0,
        help="Optional seconds to wait after each individual record (default: 0.0).",
    )
    parser.add_argument(
        "--random-ids",
        action="store_true",
        help="Generate random UUIDv4 trip_ids instead of deterministic UUIDv5 IDs.",
    )
    parser.add_argument(
        "--inject-test-anomalies",
        action="store_true",
        help="Inject 4 test anomaly records (malformed JSON, negative fare, bad time, duplicate).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Serialize records without connecting to Kafka and print the first 3 payloads.",
    )
    return parser.parse_args(argv)


def run_producer(args: argparse.Namespace) -> int:
    """Execute the controlled Parquet-to-Kafka replay loop."""
    files = resolve_parquet_files(args.parquet_path)
    logger.info("Found %d Parquet file(s): %s", len(files), [f.name for f in files])

    if args.dry_run:
        count = 0
        for key, event in iter_parquet_records(
            files=files,
            start_offset=args.start_offset,
            max_records=args.max_records,
            random_ids=args.random_ids,
        ):
            payload = json.dumps(event, allow_nan=False)
            if count < 3:
                logger.info("[DRY RUN] key=%s payload=%s", key, payload)
            count += 1
        logger.info("[DRY RUN] Validated %d serialized record(s).", count)
        return 0

    producer = build_producer(args.bootstrap_servers)
    tracker = DeliveryTracker()
    published = 0
    last_event: dict[str, Any] | None = None

    try:
        for key, event in iter_parquet_records(
            files=files,
            start_offset=args.start_offset,
            max_records=args.max_records,
            random_ids=args.random_ids,
        ):
            if _SHUTDOWN_REQUESTED:
                break

            payload_bytes = json.dumps(event, allow_nan=False).encode("utf-8")
            _produce_payload(producer, args.topic, key, payload_bytes, tracker)
            published += 1
            last_event = event

            if args.record_delay_seconds > 0:
                time.sleep(args.record_delay_seconds)

            if args.batch_size > 0 and published % args.batch_size == 0:
                producer.flush(timeout=10.0)
                logger.info(
                    "Micro-batch flushed: published=%d delivered=%d failed=%d",
                    published,
                    tracker.delivered,
                    tracker.failed,
                )
                if args.delay_seconds > 0 and not _SHUTDOWN_REQUESTED:
                    time.sleep(args.delay_seconds)

        if args.inject_test_anomalies and last_event is not None and not _SHUTDOWN_REQUESTED:
            published += _emit_test_anomalies(producer, args.topic, last_event, tracker)

    except KafkaException as exc:
        logger.exception("Kafka publishing error: %s", exc)
        return 1
    finally:
        logger.info("Flushing remaining buffered messages...")
        remaining = producer.flush(timeout=15.0)
        if remaining > 0:
            logger.warning("%d message(s) were not delivered before flush timeout.", remaining)

    logger.info(
        "Replay complete. Published=%d Delivered=%d Failed=%d",
        published,
        tracker.delivered,
        tracker.failed,
    )
    return 1 if tracker.failed > 0 else 0


def main() -> int:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    signal.signal(signal.SIGINT, _handle_shutdown_signal)
    signal.signal(signal.SIGTERM, _handle_shutdown_signal)

    args = parse_args()
    try:
        return run_producer(args)
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
