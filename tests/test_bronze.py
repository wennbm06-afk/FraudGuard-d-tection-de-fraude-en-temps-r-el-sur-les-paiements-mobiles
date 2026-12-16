"""Tests de l'étape 4 : Bronze batch (PaySim) et colonnes Bronze Kafka, sur un petit échantillon."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraudguard.common.schemas import PAYSIM_CSV_SCHEMA
from fraudguard.ingestion import bronze_batch, paysim_sample
from fraudguard.ingestion.kafka_bronze import kafka_raw_columns

pytestmark = pytest.mark.spark

KAFKA_SOURCE_SCHEMA = (
    "key binary, value binary, topic string, partition int, offset long, "
    "timestamp timestamp, timestampType int"
)


@pytest.fixture(scope="module")
def sample_csv(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("paysim") / "sample.csv"
    rows = paysim_sample.generate_rows(2_000, seed=11)
    rows.append([744, "PAYMENT", "pas-un-nombre", "C1", 0, 0, "M1", 0, 0, 0, 0])  # ligne illisible
    paysim_sample.write_csv(path, rows)
    return path


def test_bronze_batch_keeps_every_row(
    spark: SparkSession, sample_csv: Path, tmp_path: Path
) -> None:
    """Toutes les lignes sont conservées (aucun filtrage), même illisibles."""
    path = str(tmp_path / "paysim_raw")
    count = bronze_batch.run(spark, str(sample_csv), path)
    assert count == 2_001
    df = spark.read.format("delta").load(path)
    # La ligne illisible est gardée avec amount=null : la quarantaine est une règle Silver.
    assert df.filter(F.col("amount").isNull()).count() == 1


def test_bronze_batch_columns_and_partitions(
    spark: SparkSession, sample_csv: Path, tmp_path: Path
) -> None:
    """Schéma explicite + colonnes techniques ; partition day = (step - 1) // 24."""
    path = str(tmp_path / "paysim_raw")
    bronze_batch.run(spark, str(sample_csv), path)
    df = spark.read.format("delta").load(path)
    expected = PAYSIM_CSV_SCHEMA.fieldNames() + ["_ingestion_ts", "_source", "_file_name", "day"]
    assert sorted(df.columns) == sorted(expected)
    assert {r["_source"] for r in df.select("_source").distinct().collect()} == {"paysim_csv"}
    assert {r["_file_name"] for r in df.select("_file_name").distinct().collect()} == {"sample.csv"}
    bad_days = df.filter(F.col("day") != F.floor((F.col("step") - 1) / 24)).count()
    assert bad_days == 0
    days = df.agg(F.min("day"), F.max("day")).first()
    assert 0 <= days[0] and days[1] <= 30
    # Partitionnement physique par jour
    assert any(p.name.startswith("day=") for p in Path(path).iterdir())


def test_bronze_batch_is_idempotent(spark: SparkSession, sample_csv: Path, tmp_path: Path) -> None:
    """Relancer le chargement ne duplique pas les lignes (overwrite)."""
    path = str(tmp_path / "paysim_raw")
    bronze_batch.run(spark, str(sample_csv), path)
    assert bronze_batch.run(spark, str(sample_csv), path) == 2_001


def test_kafka_raw_columns_keep_value_untouched(spark: SparkSession) -> None:
    """Bronze Kafka : valeur JSON brute conservée à l'octet près, métadonnées Kafka gardées."""
    raw = '{"transaction_id": "t1", "amount": -5, "type": "UNKNOWN"}'
    df = spark.createDataFrame(
        [(b"ACC-0000001", raw.encode(), "transactions", 2, 42, datetime(2026, 1, 1), 0)],
        KAFKA_SOURCE_SCHEMA,
    )
    row = kafka_raw_columns(df, "kafka_transactions").first()
    assert row["value"] == raw
    assert row["key"] == "ACC-0000001"
    assert (row["topic"], row["partition"], row["offset"]) == ("transactions", 2, 42)
    assert row["_source"] == "kafka_transactions"
    assert row["_ingestion_ts"] is not None and row["_ingestion_date"] is not None
