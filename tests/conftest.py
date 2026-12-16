"""Fixtures pytest communes : une SparkSession locale partagée par la session de tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from fraudguard.common.spark_session import get_spark


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """SparkSession locale avec Delta (sans Kafka ni S3A, pour des tests rapides et hors ligne)."""
    session = get_spark("fraudguard-tests", with_kafka=False, with_s3=False, master="local[2]")
    yield session
    session.stop()
