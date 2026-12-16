"""Reusable PySpark schema definitions, data quality validation, and Medallion transformations.

Used by both the batch Silver/Gold notebooks (03_silver_transformation,
04_gold_analytics) and the Structured Streaming pipeline (06_streaming_pipeline)
so batch and streaming enforce identical cleaning, quarantine, enrichment, and
aggregation rules.
"""

from __future__ import annotations

from typing import Iterable, Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Explicit StructType Schemas
# ---------------------------------------------------------------------------

TAXI_ZONE_SCHEMA = StructType(
    [
        StructField("LocationID", IntegerType(), nullable=False),
        StructField("Borough", StringType(), nullable=True),
        StructField("Zone", StringType(), nullable=True),
        StructField("service_zone", StringType(), nullable=True),
    ]
)

YELLOW_TAXI_RAW_SCHEMA = StructType(
    [
        StructField("VendorID", LongType(), nullable=True),
        StructField("tpep_pickup_datetime", TimestampType(), nullable=True),
        StructField("tpep_dropoff_datetime", TimestampType(), nullable=True),
        StructField("passenger_count", LongType(), nullable=True),
        StructField("trip_distance", DoubleType(), nullable=True),
        StructField("RatecodeID", LongType(), nullable=True),
        StructField("store_and_fwd_flag", StringType(), nullable=True),
        StructField("PULocationID", LongType(), nullable=True),
        StructField("DOLocationID", LongType(), nullable=True),
        StructField("payment_type", LongType(), nullable=True),
        StructField("fare_amount", DoubleType(), nullable=True),
        StructField("extra", DoubleType(), nullable=True),
        StructField("mta_tax", DoubleType(), nullable=True),
        StructField("tip_amount", DoubleType(), nullable=True),
        StructField("tolls_amount", DoubleType(), nullable=True),
        StructField("improvement_surcharge", DoubleType(), nullable=True),
        StructField("total_amount", DoubleType(), nullable=True),
        StructField("congestion_surcharge", DoubleType(), nullable=True),
        StructField("Airport_fee", DoubleType(), nullable=True),
    ]
)

# JSON schema used when parsing Kafka string payloads via from_json().
# Timestamps are parsed as strings first so malformed timestamps can be
# quarantined individually rather than nulling the entire parsed struct.
YELLOW_TAXI_JSON_SCHEMA = StructType(
    [
        StructField("trip_id", StringType(), nullable=True),
        StructField("event_source_file", StringType(), nullable=True),
        StructField("VendorID", LongType(), nullable=True),
        StructField("tpep_pickup_datetime", StringType(), nullable=True),
        StructField("tpep_dropoff_datetime", StringType(), nullable=True),
        StructField("passenger_count", LongType(), nullable=True),
        StructField("trip_distance", DoubleType(), nullable=True),
        StructField("RatecodeID", LongType(), nullable=True),
        StructField("store_and_fwd_flag", StringType(), nullable=True),
        StructField("PULocationID", LongType(), nullable=True),
        StructField("DOLocationID", LongType(), nullable=True),
        StructField("payment_type", LongType(), nullable=True),
        StructField("fare_amount", DoubleType(), nullable=True),
        StructField("extra", DoubleType(), nullable=True),
        StructField("mta_tax", DoubleType(), nullable=True),
        StructField("tip_amount", DoubleType(), nullable=True),
        StructField("tolls_amount", DoubleType(), nullable=True),
        StructField("improvement_surcharge", DoubleType(), nullable=True),
        StructField("total_amount", DoubleType(), nullable=True),
        StructField("congestion_surcharge", DoubleType(), nullable=True),
        StructField("Airport_fee", DoubleType(), nullable=True),
    ]
)

# Canonical business columns used for batch exact-record deduplication
BATCH_DEDUP_COLUMNS: tuple[str, ...] = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
)


# ---------------------------------------------------------------------------
# Schema Alignment & Zone Helpers
# ---------------------------------------------------------------------------


def normalize_raw_columns(
    df: DataFrame,
    target_schema: StructType = YELLOW_TAXI_RAW_SCHEMA,
    preserve_extra_columns: Sequence[str] = (
        "trip_id",
        "event_source_file",
        "ingestion_timestamp",
        "source_file",
        "ingestion_date",
        "batch_id",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    ),
) -> DataFrame:
    """Align raw Yellow Taxi DataFrame columns and types to `target_schema`.

    Handles case-variant columns seen across NYC TLC releases (such as
    `airport_fee` vs `Airport_fee`), fills missing schema columns with typed
    nulls, and casts each field to its canonical Spark type.
    """
    case_map = {col_name.lower(): col_name for col_name in df.columns}
    select_exprs = []

    for field in target_schema.fields:
        matched = case_map.get(field.name.lower())
        if matched is not None:
            select_exprs.append(F.col(matched).cast(field.dataType).alias(field.name))
        else:
            select_exprs.append(F.lit(None).cast(field.dataType).alias(field.name))

    target_lower = {f.name.lower() for f in target_schema.fields}
    for extra_col in preserve_extra_columns:
        if extra_col in df.columns and extra_col.lower() not in target_lower:
            select_exprs.append(F.col(extra_col))

    return df.select(*select_exprs)


def extract_location_ids(zone_df: DataFrame) -> list[int]:
    """Collect distinct non-null LocationID integers from a small Taxi Zone lookup."""
    rows = (
        zone_df.select(F.col("LocationID").cast(IntegerType()))
        .where(F.col("LocationID").isNotNull())
        .distinct()
        .collect()
    )
    return sorted(int(row[0]) for row in rows)


# ---------------------------------------------------------------------------
# Data Quality Validation & Quarantine Separation
# ---------------------------------------------------------------------------


def validate_and_split_trips(
    df: DataFrame,
    valid_location_ids: Iterable[int] | None = None,
    max_passengers: int = 9,
    require_trip_id: bool = False,
) -> tuple[DataFrame, DataFrame]:
    """Validate Silver business rules and split into `(valid_df, rejected_df)`.

    Rules enforced (consistent across batch and streaming):
    - Missing trip_id (when `require_trip_id=True`) -> Reject
    - Missing pickup or drop-off timestamp -> Reject
    - Missing pickup or drop-off location ID -> Reject
    - Missing fare amount -> Reject
    - Drop-off before pickup -> Reject
    - Negative or null trip distance -> Reject (zero-distance trips are retained
      with `is_zero_distance=True` for investigation per requirements)
    - Negative fare or negative total amount -> Reject
    - Impossible passenger count (<= 0 or > `max_passengers`) -> Reject
    - Invalid location ID (<= 0 or absent from `valid_location_ids`) -> Quarantine
    """
    location_list = list(valid_location_ids) if valid_location_ids is not None else None

    pu_invalid = F.col("PULocationID").isNotNull() & (
        (F.col("PULocationID") <= 0)
        | (
            ~F.col("PULocationID").isin(location_list)
            if location_list is not None
            else F.lit(False)
        )
    )
    do_invalid = F.col("DOLocationID").isNotNull() & (
        (F.col("DOLocationID") <= 0)
        | (
            ~F.col("DOLocationID").isin(location_list)
            if location_list is not None
            else F.lit(False)
        )
    )

    reason_exprs = [
        F.when(F.col("tpep_pickup_datetime").isNull(), F.lit("MISSING_PICKUP_TIMESTAMP")),
        F.when(F.col("tpep_dropoff_datetime").isNull(), F.lit("MISSING_DROPOFF_TIMESTAMP")),
        F.when(
            F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(),
            F.lit("MISSING_LOCATION_ID"),
        ),
        F.when(F.col("fare_amount").isNull(), F.lit("MISSING_FARE_AMOUNT")),
        F.when(
            F.col("tpep_pickup_datetime").isNotNull()
            & F.col("tpep_dropoff_datetime").isNotNull()
            & (F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime")),
            F.lit("DROPOFF_BEFORE_PICKUP"),
        ),
        F.when(
            F.col("trip_distance").isNull() | (F.col("trip_distance") < 0),
            F.lit("NEGATIVE_OR_NULL_TRIP_DISTANCE"),
        ),
        F.when(
            F.col("fare_amount").isNotNull() & (F.col("fare_amount") < 0),
            F.lit("NEGATIVE_FARE_AMOUNT"),
        ),
        F.when(
            F.col("total_amount").isNotNull() & (F.col("total_amount") < 0),
            F.lit("NEGATIVE_TOTAL_AMOUNT"),
        ),
        F.when(
            F.col("passenger_count").isNotNull()
            & ((F.col("passenger_count") <= 0) | (F.col("passenger_count") > max_passengers)),
            F.lit("INVALID_PASSENGER_COUNT"),
        ),
        F.when(pu_invalid | do_invalid, F.lit("INVALID_LOCATION_ID")),
    ]

    if require_trip_id and "trip_id" in df.columns:
        reason_exprs.insert(
            0,
            F.when(
                F.col("trip_id").isNull() | (F.trim(F.col("trip_id")) == ""),
                F.lit("MISSING_TRIP_ID"),
            ),
        )
    elif require_trip_id:
        reason_exprs.insert(0, F.lit("MISSING_TRIP_ID"))

    annotated_df = df.withColumn("rejection_reasons", F.array_compact(F.array(*reason_exprs)))

    valid_df = (
        annotated_df.where(F.size(F.col("rejection_reasons")) == 0)
        .drop("rejection_reasons")
        .withColumn("is_zero_distance", F.col("trip_distance") == F.lit(0.0))
        .withColumn("has_missing_passenger_count", F.col("passenger_count").isNull())
    )

    rejected_df = (
        annotated_df.where(F.size(F.col("rejection_reasons")) > 0)
        .withColumn("rejection_reason", F.concat_ws(", ", F.col("rejection_reasons")))
        .withColumn("quarantined_timestamp", F.current_timestamp())
    )

    return valid_df, rejected_df


# ---------------------------------------------------------------------------
# Streaming Kafka JSON Parsing
# ---------------------------------------------------------------------------


def parse_kafka_trip_json(
    bronze_stream_df: DataFrame,
    json_col: str = "raw_json",
) -> tuple[DataFrame, DataFrame]:
    """Parse raw JSON payloads from Kafka Bronze into `(parsed_df, malformed_df)`.

    `parsed_df` flattens `YELLOW_TAXI_JSON_SCHEMA` fields, parses ISO/standard
    pickup and drop-off timestamps into `TimestampType`, and preserves Kafka
    metadata columns. `malformed_df` isolates rows where `from_json()` fails.
    """
    with_struct = bronze_stream_df.withColumn(
        "_parsed", F.from_json(F.col(json_col), YELLOW_TAXI_JSON_SCHEMA)
    )

    malformed_df = (
        with_struct.where(F.col("_parsed").isNull())
        .drop("_parsed")
        .withColumn("trip_id", F.lit(None).cast(StringType()))
        .withColumn("rejection_reasons", F.array(F.lit("MALFORMED_JSON")))
        .withColumn("rejection_reason", F.lit("MALFORMED_JSON"))
        .withColumn("quarantined_timestamp", F.current_timestamp())
    )

    metadata_cols = [
        c
        for c in ("kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingestion_timestamp", json_col)
        if c in bronze_stream_df.columns
    ]

    parsed_df = (
        with_struct.where(F.col("_parsed").isNotNull())
        .select(
            F.col("_parsed.*"),
            *[F.col(c) for c in metadata_cols],
        )
        .withColumn(
            "tpep_pickup_datetime",
            F.coalesce(
                F.to_timestamp(F.col("tpep_pickup_datetime"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.col("tpep_pickup_datetime")),
            ),
        )
        .withColumn(
            "tpep_dropoff_datetime",
            F.coalesce(
                F.to_timestamp(F.col("tpep_dropoff_datetime"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.col("tpep_dropoff_datetime")),
            ),
        )
    )

    return parsed_df, malformed_df


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------


def deduplicate_batch_trips(
    df: DataFrame,
    subset_columns: Sequence[str] = BATCH_DEDUP_COLUMNS,
) -> DataFrame:
    """Remove exact duplicate trip records in batch mode."""
    existing_subset = [col_name for col_name in subset_columns if col_name in df.columns]
    if not existing_subset:
        return df.dropDuplicates()
    return df.dropDuplicates(existing_subset)


def deduplicate_streaming_trips(
    df: DataFrame,
    watermark_column: str = "tpep_pickup_datetime",
    watermark_delay: str = "10 minutes",
    dedup_key: str = "trip_id",
) -> DataFrame:
    """Apply an event-time watermark and stateful deduplication on `trip_id`."""
    return df.withWatermark(watermark_column, watermark_delay).dropDuplicates([dedup_key])


# ---------------------------------------------------------------------------
# Derived Columns & Taxi Zone Enrichment
# ---------------------------------------------------------------------------


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Derive duration, temporal partitions, total_fare, average_speed, and payment label."""
    duration_minutes_col = (
        F.unix_timestamp(F.col("tpep_dropoff_datetime"))
        - F.unix_timestamp(F.col("tpep_pickup_datetime"))
    ) / F.lit(60.0)

    total_fare_col = (
        F.coalesce(F.col("fare_amount"), F.lit(0.0))
        + F.coalesce(F.col("extra"), F.lit(0.0))
        + F.coalesce(F.col("mta_tax"), F.lit(0.0))
        + F.coalesce(F.col("tip_amount"), F.lit(0.0))
        + F.coalesce(F.col("tolls_amount"), F.lit(0.0))
        + F.coalesce(F.col("improvement_surcharge"), F.lit(0.0))
        + F.coalesce(F.col("congestion_surcharge"), F.lit(0.0))
        + F.coalesce(F.col("Airport_fee"), F.lit(0.0))
    )

    payment_type_name_col = (
        F.when(F.col("payment_type") == 1, F.lit("Credit card"))
        .when(F.col("payment_type") == 2, F.lit("Cash"))
        .when(F.col("payment_type") == 3, F.lit("No charge"))
        .when(F.col("payment_type") == 4, F.lit("Dispute"))
        .when(F.col("payment_type") == 5, F.lit("Unknown"))
        .when(F.col("payment_type") == 6, F.lit("Voided trip"))
        .otherwise(F.lit("Other"))
    )

    enriched = (
        df.withColumn("trip_duration_minutes", F.round(duration_minutes_col, 2))
        .withColumn("pickup_date", F.to_date(F.col("tpep_pickup_datetime")))
        .withColumn("pickup_hour", F.hour(F.col("tpep_pickup_datetime")))
        .withColumn("pickup_day", F.date_format(F.col("tpep_pickup_datetime"), "EEEE"))
        .withColumn("pickup_month", F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM"))
        .withColumn("total_fare", F.round(total_fare_col, 2))
        .withColumn("payment_type_name", payment_type_name_col)
    )

    # Calculate average speed (mph) only for trips with positive duration and distance
    return enriched.withColumn(
        "average_speed",
        F.when(
            (F.col("trip_duration_minutes") > 0) & (F.col("trip_distance") > 0),
            F.round(
                F.col("trip_distance") / (F.col("trip_duration_minutes") / F.lit(60.0)),
                2,
            ),
        ).otherwise(F.lit(None).cast(DoubleType())),
    )


def enrich_with_taxi_zones(df: DataFrame, zone_df: DataFrame) -> DataFrame:
    """Enrich trip records with pickup and drop-off zone attributes via broadcast joins."""
    pickup_lookup = F.broadcast(
        zone_df.select(
            F.col("LocationID").alias("_pu_location_id"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
            F.col("service_zone").alias("pickup_service_zone"),
        )
    )
    dropoff_lookup = F.broadcast(
        zone_df.select(
            F.col("LocationID").alias("_do_location_id"),
            F.col("Borough").alias("dropoff_borough"),
            F.col("Zone").alias("dropoff_zone"),
            F.col("service_zone").alias("dropoff_service_zone"),
        )
    )

    return (
        df.join(
            pickup_lookup,
            F.col("PULocationID") == F.col("_pu_location_id"),
            how="left",
        )
        .drop("_pu_location_id")
        .join(
            dropoff_lookup,
            F.col("DOLocationID") == F.col("_do_location_id"),
            how="left",
        )
        .drop("_do_location_id")
    )


def transform_silver_trips(
    raw_df: DataFrame,
    zone_df: DataFrame,
    valid_location_ids: Iterable[int] | None = None,
    deduplicate_batch: bool = True,
    max_passengers: int = 9,
) -> tuple[DataFrame, DataFrame]:
    """Run the full Silver cleaning, deduplication, derivation, and enrichment pipeline."""
    valid_df, rejected_df = validate_and_split_trips(
        raw_df,
        valid_location_ids=valid_location_ids,
        max_passengers=max_passengers,
    )
    if deduplicate_batch:
        valid_df = deduplicate_batch_trips(valid_df)

    valid_df = add_derived_columns(valid_df)
    valid_df = enrich_with_taxi_zones(valid_df, zone_df)
    return valid_df, rejected_df


# ---------------------------------------------------------------------------
# Gold Analytical Aggregations
# ---------------------------------------------------------------------------


def compute_gold_daily_revenue(silver_df: DataFrame) -> DataFrame:
    """Aggregate daily revenue, fares, tips, tolls, and trip counts."""
    return (
        silver_df.groupBy("pickup_date", "pickup_month", "pickup_day")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.sum("fare_amount"), 2).alias("total_fare"),
            F.round(F.sum("tip_amount"), 2).alias("total_tips"),
            F.round(F.sum("tolls_amount"), 2).alias("total_tolls"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_per_trip"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_per_trip"),
        )
        .orderBy("pickup_date")
    )


def compute_gold_hourly_trips(silver_df: DataFrame) -> DataFrame:
    """Aggregate hourly trip volume, revenue, duration, and speed trends."""
    return (
        silver_df.groupBy("pickup_month", "pickup_day", "pickup_hour")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("average_speed"), 2).alias("avg_speed_mph"),
        )
        .orderBy("pickup_month", "pickup_day", "pickup_hour")
    )


def compute_gold_zone_analysis(silver_df: DataFrame) -> DataFrame:
    """Aggregate trip volume and revenue by pickup/drop-off zone pairs."""
    return (
        silver_df.groupBy(
            "PULocationID",
            "pickup_borough",
            "pickup_zone",
            "DOLocationID",
            "dropoff_borough",
            "dropoff_zone",
        )
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
        )
        .orderBy(F.desc("total_trips"))
    )


def compute_gold_payment_analysis(silver_df: DataFrame) -> DataFrame:
    """Aggregate trip volume, revenue, and tipping behavior by payment method."""
    return (
        silver_df.groupBy("payment_type", "payment_type_name")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.sum("tip_amount"), 2).alias("total_tips"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
        )
        .orderBy(F.desc("total_trips"))
    )


def compute_gold_trip_metrics(silver_df: DataFrame) -> DataFrame:
    """Aggregate monthly duration, distance, fare, and speed KPIs."""
    return (
        silver_df.groupBy("pickup_month")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum(F.when(F.col("is_zero_distance"), 1).otherwise(0)).alias("zero_distance_trips"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
            F.round(F.max("trip_duration_minutes"), 2).alias("max_duration_minutes"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.max("trip_distance"), 2).alias("max_distance"),
            F.round(F.avg("average_speed"), 2).alias("avg_speed_mph"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_amount"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy("pickup_month")
    )


# ---------------------------------------------------------------------------
# Data Quality Metrics Helper
# ---------------------------------------------------------------------------


def build_data_quality_metrics_df(
    spark: SparkSession,
    pipeline_name: str,
    batch_id: str,
    total_received: int,
    valid_records: int,
    rejected_records: int,
    duplicate_records: int,
    null_pickup_or_dropoff: int,
    processing_duration_seconds: float,
) -> DataFrame:
    """Create a single-row DataFrame summarizing pipeline data quality metrics."""
    schema = StructType(
        [
            StructField("pipeline_name", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("total_received", LongType(), False),
            StructField("valid_records", LongType(), False),
            StructField("rejected_records", LongType(), False),
            StructField("duplicate_records", LongType(), False),
            StructField("null_pickup_or_dropoff", LongType(), False),
            StructField("processing_duration_seconds", DoubleType(), False),
        ]
    )
    row = [
        (
            pipeline_name,
            batch_id,
            int(total_received),
            int(valid_records),
            int(rejected_records),
            int(duplicate_records),
            int(null_pickup_or_dropoff),
            round(float(processing_duration_seconds), 3),
        )
    ]
    return spark.createDataFrame(row, schema=schema).withColumn(
        "recorded_at", F.current_timestamp()
    )
