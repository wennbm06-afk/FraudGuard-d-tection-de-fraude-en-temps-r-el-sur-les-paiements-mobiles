"""Tests de l'étape 0 : configuration et SparkSession Delta."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from fraudguard.common import config
from fraudguard.common.spark_session import _extra_packages


def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Les paramètres viennent des variables d'environnement."""
    monkeypatch.setenv("LAKEHOUSE_ROOT", "s3a://lakehouse/")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "8")
    config.get_settings.cache_clear()
    settings = config.get_settings()
    assert settings.table_path("bronze", "paysim_raw") == "s3a://lakehouse/bronze/paysim_raw"
    assert settings.checkpoint_path("bronze_stream") == "s3a://lakehouse/_checkpoints/bronze_stream"
    assert settings.spark_shuffle_partitions == 8
    config.get_settings.cache_clear()


def test_pii_salt_required(monkeypatch: pytest.MonkeyPatch) -> None:
    """Le sel PII est obligatoire : aucune valeur par défaut dans le code."""
    monkeypatch.delenv("PII_SALT", raising=False)
    with pytest.raises(RuntimeError):
        config.get_pii_salt()


def test_extra_packages_versions() -> None:
    """Les packages Kafka et S3A sont alignés sur les versions épinglées."""
    packages = _extra_packages(with_kafka=True, with_s3=True)
    assert any(p.startswith("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.") for p in packages)
    assert "org.apache.hadoop:hadoop-aws:3.3.4" in packages
    assert "com.amazonaws:aws-java-sdk-bundle:1.12.262" in packages


@pytest.mark.spark
def test_delta_write_read(spark: SparkSession, tmp_path: Path) -> None:
    """La SparkSession écrit puis relit une table Delta, avec historique de versions."""
    assert spark.version.startswith("3.5.")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "1"  # réglage des tests

    path = str(tmp_path / "delta_smoke")
    df = spark.createDataFrame(
        [("t1", "TRANSFER", 100.0), ("t2", "CASH_OUT", 250.5)],
        "transaction_id string, type string, amount double",
    )
    df.write.format("delta").mode("overwrite").save(path)
    spark.createDataFrame([("t3", "PAYMENT", 9.99)], df.schema).write.format("delta").mode(
        "append"
    ).save(path)

    result = spark.read.format("delta").load(path)
    assert result.count() == 3
    # Time travel : la version 0 ne contient que les deux premières lignes.
    assert spark.read.format("delta").option("versionAsOf", 0).load(path).count() == 2
