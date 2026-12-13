"""Shared pytest fixtures for NYC Taxi Data Engineering unit tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession for PySpark transformation tests.

    Skips Spark-dependent tests cleanly if `pyspark` or a compatible JVM is not
    installed in the current test environment.
    """
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("nyc-taxi-unit-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"Unable to start local SparkSession ({pyspark.__version__}): {exc}")
        return

    yield session
    session.stop()
