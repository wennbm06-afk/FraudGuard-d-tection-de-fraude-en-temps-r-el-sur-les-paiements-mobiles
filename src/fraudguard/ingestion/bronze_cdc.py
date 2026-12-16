"""Bronze CDC : topics Debezium -> bronze/cdc_customers, cdc_accounts, cdc_merchants (Delta).

L'enveloppe Debezium (before, after, op, source, ts_ms) est conservée telle quelle dans `value` ;
elle est appliquée par MERGE en Silver. Une requête de streaming (et un checkpoint) par table.

    python -m fraudguard.ingestion.bronze_cdc --available-now    # rattrapage puis arrêt (batch)
    python -m fraudguard.ingestion.bronze_cdc --timeout 120
"""

from __future__ import annotations

import argparse
import logging
import time

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark
from fraudguard.ingestion.kafka_bronze import start_kafka_to_delta

logger = logging.getLogger(__name__)

SOURCE = "cdc_postgres"
# table Bronze -> topic Debezium (préfixe bank, schéma public)
CDC_TABLES = {
    "cdc_customers": "bank.public.customers",
    "cdc_accounts": "bank.public.accounts",
    "cdc_merchants": "bank.public.merchants",
}


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Bronze CDC Debezium")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--timeout", type=float, default=None, help="arrêt après N secondes")
    args = parser.parse_args(argv)

    spark = get_spark("bronze-cdc")
    try:
        queries = [
            start_kafka_to_delta(
                spark,
                settings,
                topics=[topic],
                source=SOURCE,
                table_path=settings.table_path("bronze", table),
                checkpoint=settings.checkpoint_path(f"bronze_{table}"),
                trigger_seconds=args.trigger_seconds,
                available_now=args.available_now,
                query_name=f"bronze_{table}",
            )
            for table, topic in CDC_TABLES.items()
        ]
        # Échéance commune à toutes les requêtes (et non un délai par requête)
        deadline = time.monotonic() + args.timeout if args.timeout else None
        for query in queries:
            remaining = None if deadline is None else max(deadline - time.monotonic(), 0.1)
            query.awaitTermination(remaining)
        for query in queries:
            if query.isActive:
                query.stop()
        for table in CDC_TABLES:
            count = spark.read.format("delta").load(settings.table_path("bronze", table)).count()
            logger.info("bronze.%s : %d lignes", table, count)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
