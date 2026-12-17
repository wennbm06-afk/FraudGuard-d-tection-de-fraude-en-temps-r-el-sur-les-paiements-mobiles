"""Gold features : silver.transactions + référentiel -> gold/features (features + label isFraud).

python -m fraudguard.gold.features
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession

from fraudguard.common.config import Settings, get_settings
from fraudguard.common.features import build_features
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)


def load_silver(spark: SparkSession, settings: Settings) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Tables Silver nécessaires (transactions, comptes, clients)."""

    def read(name: str) -> DataFrame:
        return spark.read.format("delta").load(settings.table_path("silver", name))

    return read("transactions"), read("accounts"), read("customers")


def run(spark: SparkSession, settings: Settings) -> int:
    """Calcule et écrit gold/features (overwrite, idempotent)."""
    tx, accounts, customers = load_silver(spark, settings)
    features = build_features(tx, accounts, customers)
    path = settings.table_path("gold", "features")
    features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
        "event_date"
    ).save(path)
    count = spark.read.format("delta").load(path).count()
    logger.info("gold.features : %d lignes", count)
    return count


def main() -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    spark = get_spark("gold-features", with_kafka=False)
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
