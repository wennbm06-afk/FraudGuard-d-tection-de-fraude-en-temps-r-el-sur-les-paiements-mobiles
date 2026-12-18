"""Maintenance Delta : OPTIMIZE (compactage) et VACUUM (purge des fichiers obsolètes).

python -m fraudguard.gold.maintenance [--retention-hours 168]
"""

from __future__ import annotations

import argparse
import logging

from delta.tables import DeltaTable

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

TABLES = [
    ("bronze", "paysim_raw"),
    ("bronze", "transactions_raw"),
    ("silver", "transactions"),
    ("silver", "quarantine"),
    ("silver", "customers"),
    ("silver", "accounts"),
    ("gold", "features"),
    ("gold", "fraud_scores"),
    ("gold", "fraud_cube"),
    ("gold", "kpi_daily"),
]


def main(argv: list[str] | None = None) -> None:
    """OPTIMIZE puis VACUUM sur chaque table existante (rétention 7 jours par défaut)."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Maintenance des tables Delta")
    parser.add_argument("--retention-hours", type=int, default=168)
    args = parser.parse_args(argv)
    settings = get_settings()
    spark = get_spark("delta-maintenance", with_kafka=False)
    try:
        for layer, table in TABLES:
            path = settings.table_path(layer, table)
            if not DeltaTable.isDeltaTable(spark, path):
                logger.info("%s.%s absente : ignorée", layer, table)
                continue
            dt = DeltaTable.forPath(spark, path)
            metrics = dt.optimize().executeCompaction().select("metrics.*").first()
            dt.vacuum(args.retention_hours)
            logger.info(
                "%s.%s : %s fichiers compactés en %s, VACUUM %d h",
                layer, table, metrics["numFilesRemoved"], metrics["numFilesAdded"],
                args.retention_hours,
            )  # fmt: skip
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
