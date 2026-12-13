"""Reusable PySpark schema definitions, cleaning, and Medallion transformations.

Used by Bronze ingestion (02_bronze_ingestion) and the batch Silver pipeline
(03_silver_transformation) to enforce canonical schemas, deduplication,
derived metrics, and broadcast Taxi Zone enrichment.
"""

from __future__ import annotations

from typing import Iterable, Sequence

from pyspark.sql import DataFrame, functions as F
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
        "ingestion_timestamp",
        "source_file",
        "ingestion_date",
        "batch_id",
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
# Silver Cleaning & Deduplication
# ---------------------------------------------------------------------------


def filter_valid_trips(
    df: DataFrame,
    valid_location_ids: Iterable[int] | None = None,
    max_passengers: int = 9,
) -> DataFrame:
    """Filter raw trips to records satisfying Silver business rules."""
    location_list = list(valid_location_ids) if valid_location_ids is not None else None

    valid_condition = (
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & F.col("PULocationID").isNotNull()
        & F.col("DOLocationID").isNotNull()
        & F.col("fare_amount").isNotNull()
        & (F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
        & F.col("trip_distance").isNotNull()
        & (F.col("trip_distance") >= 0)
        & (F.col("fare_amount") >= 0)
        & (F.col("total_amount").isNull() | (F.col("total_amount") >= 0))
        & (
            F.col("passenger_count").isNull()
            | ((F.col("passenger_count") > 0) & (F.col("passenger_count") <= max_passengers))
        )
        & (F.col("PULocationID") > 0)
        & (F.col("DOLocationID") > 0)
    )

    if location_list is not None:
        valid_condition = (
            valid_condition
            & F.col("PULocationID").isin(location_list)
            & F.col("DOLocationID").isin(location_list)
        )

    return (
        df.where(valid_condition)
        .withColumn("is_zero_distance", F.col("trip_distance") == F.lit(0.0))
        .withColumn("has_missing_passenger_count", F.col("passenger_count").isNull())
    )


def deduplicate_batch_trips(
    df: DataFrame,
    subset_columns: Sequence[str] = BATCH_DEDUP_COLUMNS,
) -> DataFrame:
    """Remove exact duplicate trip records in batch mode."""
    existing_subset = [col_name for col_name in subset_columns if col_name in df.columns]
    if not existing_subset:
        return df.dropDuplicates()
    return df.dropDuplicates(existing_subset)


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
