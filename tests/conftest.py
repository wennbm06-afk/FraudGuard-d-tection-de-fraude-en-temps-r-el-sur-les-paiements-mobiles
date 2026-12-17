"""Fixtures pytest communes : une SparkSession locale partagée par la session de tests."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace

import pytest
from pyspark.sql import SparkSession

from fraudguard.common.config import get_settings
from fraudguard.common.spark_session import get_spark


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """SparkSession locale avec Delta (sans Kafka ni S3A), réglée pour de petits volumes."""
    settings = replace(get_settings(), spark_shuffle_partitions=1, spark_driver_memory="1g")
    session = get_spark(
        "fraudguard-tests", with_kafka=False, with_s3=False, master="local[2]", settings=settings
    )
    # Petits jeux de données : moins de tâches par opération Delta
    session.conf.set("spark.databricks.delta.snapshotPartitions", "1")
    session.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    yield session
    session.stop()
