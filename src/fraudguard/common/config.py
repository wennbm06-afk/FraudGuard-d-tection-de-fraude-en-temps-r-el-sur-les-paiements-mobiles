"""Configuration centralisée, lue uniquement depuis les variables d'environnement."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache

try:  # python-dotenv est optionnel à l'exécution (absent dans certains conteneurs)
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _env(name: str, default: str | None = None, *, required: bool = False) -> str:
    """Lit une variable d'environnement ; lève une erreur si elle est obligatoire et absente."""
    value = os.getenv(name, default)
    if required and not value:
        raise RuntimeError(f"Variable d'environnement obligatoire manquante : {name}")
    return value or ""


@dataclass(frozen=True)
class Settings:
    """Paramètres d'exécution de FraudGuard."""

    # MinIO / S3A
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    lakehouse_root: str

    # Kafka
    kafka_bootstrap: str
    topic_transactions: str
    topic_alerts: str
    topic_scores: str
    connect_url: str

    # PostgreSQL (base bank pour le CDC)
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_bank_db: str
    pg_analytics_db: str

    # MLflow
    mlflow_tracking_uri: str

    # Données PaySim
    paysim_csv: str
    paysim_stream_from_step: int
    paysim_epoch: str

    # Métriques Prometheus du producteur
    producer_metrics_port: int

    # Spark
    spark_driver_memory: str
    spark_shuffle_partitions: int

    @property
    def pg_bank_dsn(self) -> str:
        """Chaîne de connexion psycopg vers la base bank."""
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_bank_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )

    def pg_dsn(self, dbname: str) -> str:
        """Chaîne de connexion psycopg vers une base de l'instance PostgreSQL."""
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={dbname} "
            f"user={self.pg_user} password={self.pg_password}"
        )

    def table_path(self, layer: str, table: str) -> str:
        """Chemin d'une table Delta : <lakehouse_root>/<couche>/<table>."""
        return f"{self.lakehouse_root.rstrip('/')}/{layer}/{table}"

    def checkpoint_path(self, job: str) -> str:
        """Chemin du checkpoint d'un job de streaming."""
        return f"{self.lakehouse_root.rstrip('/')}/_checkpoints/{job}"


def get_pii_salt() -> str:
    """Sel de pseudonymisation (PII_SALT), obligatoire et jamais codé en dur."""
    return _env("PII_SALT", required=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Construit les paramètres depuis l'environnement (mis en cache)."""
    return Settings(
        minio_endpoint=_env("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        minio_access_key=_env("MINIO_ROOT_USER", "minioadmin"),
        minio_secret_key=_env("MINIO_ROOT_PASSWORD", "minioadmin"),
        lakehouse_root=_env("LAKEHOUSE_ROOT", "s3a://lakehouse"),
        kafka_bootstrap=_env("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topic_transactions=_env("KAFKA_TOPIC_TRANSACTIONS", "transactions"),
        topic_alerts=_env("KAFKA_TOPIC_ALERTS", "fraud_alerts"),
        topic_scores=_env("KAFKA_TOPIC_SCORES", "fraud_scores_live"),
        connect_url=_env("KAFKA_CONNECT_URL", "http://127.0.0.1:8083"),
        pg_host=_env("POSTGRES_HOST", "127.0.0.1"),
        pg_port=int(_env("POSTGRES_PORT", "5432")),
        pg_user=_env("POSTGRES_USER", "fraudguard"),
        pg_password=_env("POSTGRES_PASSWORD", "fraudguard"),
        pg_bank_db=_env("POSTGRES_BANK_DB", "bank"),
        pg_analytics_db=_env("POSTGRES_ANALYTICS_DB", "analytics"),
        mlflow_tracking_uri=_env("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"),
        paysim_csv=_env("PAYSIM_CSV", "data/raw/PS_20174392719_1491204439457_log.csv"),
        paysim_stream_from_step=int(_env("PAYSIM_STREAM_FROM_STEP", "601")),
        paysim_epoch=_env("PAYSIM_EPOCH", "2026-11-01T00:00:00Z"),
        producer_metrics_port=int(_env("PRODUCER_METRICS_PORT", "8000")),
        spark_driver_memory=_env("SPARK_DRIVER_MEMORY", "4g"),
        spark_shuffle_partitions=int(_env("SPARK_SHUFFLE_PARTITIONS", "8")),
    )
