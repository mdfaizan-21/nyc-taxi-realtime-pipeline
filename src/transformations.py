"""Reusable PySpark schema definitions and ingestion helpers for NYC Taxi pipelines.

Used by Bronze ingestion (02_bronze_ingestion) to enforce canonical schemas and
column normalization before downstream Silver/Gold processing.
"""

from __future__ import annotations

from typing import Sequence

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


# ---------------------------------------------------------------------------
# Schema Alignment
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
