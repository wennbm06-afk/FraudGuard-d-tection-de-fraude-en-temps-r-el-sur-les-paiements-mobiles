"""Bronze streaming : topic Kafka `transactions` -> bronze/transactions_raw (Delta).

Valeur JSON conservée brute (parsing et validation en Silver), checkpoint dans le lakehouse,
déclenchement toutes les 2 secondes.

    python -m fraudguard.ingestion.bronze_stream                    # en continu
    python -m fraudguard.ingestion.bronze_stream --timeout 120      # s'arrête après 120 s
    python -m fraudguard.ingestion.bronze_stream --available-now    # rattrapage puis arrêt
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

SOURCE = "kafka_transactions"
TABLE = "transactions_raw"


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Bronze streaming des transactions")
    parser.add_argument("--trigger-seconds", type=int, default=2)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--timeout", type=float, default=None, help="arrêt après N secondes")
    parser.add_argument("--table-path", default=settings.table_path("bronze", TABLE))
    parser.add_argument("--checkpoint", default=settings.checkpoint_path("bronze_transactions"))
    args = parser.parse_args(argv)

    spark = get_spark("bronze-stream")
    try:
        query = start_kafka_to_delta(
            spark,
            settings,
            topics=[settings.topic_transactions],
            source=SOURCE,
            table_path=args.table_path,
            checkpoint=args.checkpoint,
            trigger_seconds=args.trigger_seconds,
            available_now=args.available_now,
            query_name="bronze_transactions",
        )
        deadline = time.monotonic() + args.timeout if args.timeout else None
        total, last_batch = 0, None
        while query.isActive and (deadline is None or time.monotonic() < deadline):
            query.awaitTermination(10)
            for progress in query.recentProgress:
                if progress["batchId"] != last_batch and (
                    last_batch is None or progress["batchId"] > last_batch
                ):
                    total += progress["numInputRows"]
                    last_batch = progress["batchId"]
            logger.info(
                "Micro-batch %s : %d lignes ingérées depuis le démarrage", last_batch, total
            )
        if query.isActive:
            query.stop()
        count = spark.read.format("delta").load(args.table_path).count()
        logger.info("bronze.%s : %d lignes au total", TABLE, count)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
