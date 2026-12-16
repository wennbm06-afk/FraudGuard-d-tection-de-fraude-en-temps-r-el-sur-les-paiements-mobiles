"""Création de la SparkSession commune (Delta Lake, S3A vers MinIO, Kafka)."""

from __future__ import annotations

import logging

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from fraudguard.common.config import Settings, get_settings

logger = logging.getLogger(__name__)

# Versions alignées sur la stack épinglée (Spark 3.5.x, Hadoop 3.3.4 embarqué par PySpark).
SCALA_BINARY = "2.12"
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_BUNDLE_VERSION = "1.12.262"


def _extra_packages(with_kafka: bool, with_s3: bool) -> list[str]:
    """Packages Maven à ajouter en plus de Delta (ajouté par configure_spark_with_delta_pip)."""
    packages: list[str] = []
    if with_kafka:
        # Le connecteur Kafka doit avoir exactement la version de Spark.
        packages.append(
            f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY}:{pyspark.__version__}"
        )
    if with_s3:
        packages += [
            f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
            f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_BUNDLE_VERSION}",
        ]
    return packages


def _configure_s3a(builder: SparkSession.Builder, settings: Settings) -> SparkSession.Builder:
    """Configure le connecteur S3A pour MinIO (path-style, sans SSL en local)."""
    endpoint = settings.minio_endpoint
    return (
        builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", settings.minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")))
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )


def get_spark(
    app_name: str,
    *,
    with_kafka: bool = True,
    with_s3: bool = True,
    master: str = "local[*]",
    settings: Settings | None = None,
) -> SparkSession:
    """Renvoie une SparkSession locale configurée pour Delta, MinIO (S3A) et Kafka.

    `with_kafka` / `with_s3` évitent de télécharger des jars inutiles (tests unitaires).
    """
    settings = settings or get_settings()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if with_s3:
        builder = _configure_s3a(builder, settings)

    extra = _extra_packages(with_kafka, with_s3)
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "SparkSession '%s' prête (Spark %s, kafka=%s, s3=%s)",
        app_name,
        spark.version,
        with_kafka,
        with_s3,
    )
    return spark
