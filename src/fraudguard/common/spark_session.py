"""Création de la SparkSession commune (Delta Lake, S3A vers MinIO, Kafka)."""

from __future__ import annotations

import logging
import os
import sys
from importlib.metadata import version
from pathlib import Path

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from fraudguard.common.config import Settings, get_settings

logger = logging.getLogger(__name__)

# Versions alignées sur la stack épinglée (Spark 3.5.x, Hadoop 3.3.4 embarqué par PySpark).
SCALA_BINARY = "2.12"
DELTA_VERSION = version("delta-spark")
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_BUNDLE_VERSION = "1.12.262"

PROJECT_ROOT = Path(__file__).resolve().parents[3]


def _prepare_windows_env() -> None:
    """Sous Windows : JDK 17 et winutils locaux (tools/), si l'environnement ne les fournit pas.

    Permet de lancer directement `python -m fraudguard...` sans passer par tasks.ps1.
    """
    if os.name != "nt":
        return
    tools = PROJECT_ROOT / "tools"
    java_home = os.environ.get("JAVA_HOME", "")
    if "17" not in Path(java_home).name and (tools / "jdk-17" / "bin" / "java.exe").exists():
        os.environ["JAVA_HOME"] = str(tools / "jdk-17")
        os.environ["PATH"] = f"{tools / 'jdk-17' / 'bin'}{os.pathsep}{os.environ['PATH']}"
    hadoop = tools / "hadoop"
    if not os.environ.get("HADOOP_HOME") and (hadoop / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop)
        os.environ["PATH"] = f"{hadoop / 'bin'}{os.pathsep}{os.environ['PATH']}"
    # Magasin de certificats Windows pour le téléchargement des jars (proxy/antivirus HTTPS)
    os.environ.setdefault("JDK_JAVA_OPTIONS", "-Djavax.net.ssl.trustStoreType=Windows-ROOT")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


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


def _cached_jars(with_kafka: bool, with_s3: bool) -> list[Path]:
    """Jars déjà présents dans ~/.ivy2/jars ; liste vide s'il en manque un (Ivy les télécharge).

    Les placer dans le classpath évite que Spark se les recopie à lui-même au démarrage
    (~300 Mo), étape qui pouvait rester bloquée sous Windows.
    """
    names = [
        f"io.delta_delta-spark_{SCALA_BINARY}-{DELTA_VERSION}.jar",
        f"io.delta_delta-storage-{DELTA_VERSION}.jar",
    ]
    if with_kafka:
        names += [
            f"org.apache.spark_spark-sql-kafka-0-10_{SCALA_BINARY}-{pyspark.__version__}.jar",
            f"org.apache.spark_spark-token-provider-kafka-0-10_{SCALA_BINARY}"
            f"-{pyspark.__version__}.jar",
            "org.apache.kafka_kafka-clients-3.4.1.jar",
            "org.apache.commons_commons-pool2-2.11.1.jar",
        ]
    if with_s3:
        names += [
            f"org.apache.hadoop_hadoop-aws-{HADOOP_AWS_VERSION}.jar",
            f"com.amazonaws_aws-java-sdk-bundle-{AWS_SDK_BUNDLE_VERSION}.jar",
            "org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar",
        ]
    jars = [Path.home() / ".ivy2" / "jars" / name for name in names]
    return jars if all(jar.exists() for jar in jars) else []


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
    _prepare_windows_env()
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
        # Mode local : driver lié à 127.0.0.1 (évite la résolution du nom d'hôte sous Windows)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    log4j = PROJECT_ROOT / "conf" / "log4j2.properties"
    if log4j.exists():
        builder = builder.config(
            "spark.driver.extraJavaOptions", f"-Dlog4j.configurationFile={log4j.as_uri()}"
        )
    if with_s3:
        builder = _configure_s3a(builder, settings)

    jars = _cached_jars(with_kafka, with_s3)
    if jars:
        classpath = os.pathsep.join(str(jar) for jar in jars)
        spark = builder.config("spark.driver.extraClassPath", classpath).getOrCreate()
    else:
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
