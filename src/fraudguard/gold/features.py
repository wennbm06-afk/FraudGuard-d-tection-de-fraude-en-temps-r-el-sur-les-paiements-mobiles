"""Gold features : silver.transactions + référentiel -> gold/features (features + label isFraud).

python -m fraudguard.gold.features                        # tout l'historique
python -m fraudguard.gold.features --account-share 0.2    # démonstration : 20 % des comptes
"""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.features import build_features, sample_accounts
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.pii import hash_id
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)


def load_silver(spark: SparkSession, settings: Settings) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Tables Silver nécessaires (transactions, comptes, clients)."""

    def read(name: str) -> DataFrame:
        return spark.read.format("delta").load(settings.table_path("silver", name))

    return read("transactions"), read("accounts"), read("customers")


def demo_account_key(spark: SparkSession) -> str:
    """Clé pseudonyme du compte client de démonstration (APP_CLIENT_ACCOUNT)."""
    account = os.getenv("APP_CLIENT_ACCOUNT", "ACC-0000042")
    return spark.range(1).select(hash_id(F.lit(account), get_pii_salt())).first()[0]


def run(spark: SparkSession, settings: Settings, account_share: float = 1.0) -> int:
    """Calcule et écrit gold/features (overwrite, idempotent)."""
    tx, accounts, customers = load_silver(spark, settings)
    if account_share < 1.0:
        tx = sample_accounts(tx, account_share, keep=[demo_account_key(spark)])
        logger.info("Mode démonstration : %.0f %% des comptes", 100 * account_share)
    features = build_features(tx, accounts, customers)
    path = settings.table_path("gold", "features")
    features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
        "event_date"
    ).save(path)
    count = spark.read.format("delta").load(path).count()
    logger.info("gold.features : %d lignes", count)
    return count


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()  # charge aussi .env
    default_share = float(os.getenv("GOLD_ACCOUNT_SHARE") or 1.0)
    parser = argparse.ArgumentParser(description="Features Gold")
    parser.add_argument(
        "--account-share", type=float, default=default_share, help="part des comptes (0 à 1)"
    )
    args = parser.parse_args(argv)
    if not 0 < args.account_share <= 1:
        parser.error("--account-share doit être dans ]0, 1]")
    spark = get_spark("gold-features", with_kafka=False)
    try:
        run(spark, settings, args.account_share)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
