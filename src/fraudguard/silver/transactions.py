"""Silver transactions : Bronze -> silver/transactions, silver/quarantine, id_map restreinte.

Le batch et le streaming appellent EXACTEMENT la même fonction `common.silver.process()`
(règles de common/rules.py puis pseudonymisation de common/pii.py) :
- batch (`--mode batch`, couche batch nocturne) : recalcule tout depuis Bronze (historique PaySim
  avant la coupure + toutes les transactions reçues par Kafka), puis remplace les tables ;
- streaming (`--mode stream`, couche speed) : lit bronze/transactions_raw en continu, et chaque
  micro-batch passe par process() puis par un MERGE (insertion si le transaction_id est nouveau),
  ce qui déduplique aussi entre micro-batchs.

    python -m fraudguard.silver.transactions --mode batch
    python -m fraudguard.silver.transactions --mode stream --timeout 120
"""

from __future__ import annotations

import argparse
import logging
import time
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common import rules
from fraudguard.common.bank import count_accounts
from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.delta_utils import ID_MAP_KEYS, merge_insert_new
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.silver import process
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SilverPaths:
    """Emplacements des tables Silver des transactions."""

    transactions: str
    quarantine: str
    id_map: str

    @classmethod
    def from_settings(cls, settings: Settings) -> SilverPaths:
        """Chemins issus de la configuration (LAKEHOUSE_ROOT)."""
        return cls(
            transactions=settings.table_path("silver", "transactions"),
            quarantine=settings.table_path("silver", "quarantine"),
            id_map=settings.table_path("silver_restricted", "id_map"),
        )


# ------------------------------------------------------------------- batch
def build_batch_input(
    spark: SparkSession, settings: Settings, n_accounts: int, cutoff_step: int
) -> DataFrame:
    """Historique PaySim (steps < coupure) + toutes les transactions Kafka reçues en Bronze."""
    sources = []
    paysim_path = settings.table_path("bronze", "paysim_raw")
    if DeltaTable.isDeltaTable(spark, paysim_path):
        paysim = spark.read.format("delta").load(paysim_path).where(F.col("step") < cutoff_step)
        sources.append(rules.paysim_to_transactions(paysim, n_accounts, settings.paysim_epoch))
    kafka_path = settings.table_path("bronze", "transactions_raw")
    if DeltaTable.isDeltaTable(spark, kafka_path):
        sources.append(rules.parse_kafka_transactions(spark.read.format("delta").load(kafka_path)))
    if not sources:
        raise SystemExit("Aucune table Bronze de transactions : lancer d'abord l'étape 4.")
    return rules.union_sources(*sources)


def run_batch(spark: SparkSession, df: DataFrame, paths: SilverPaths, salt: str) -> None:
    """Recalcul complet : les tables Silver sont remplacées (idempotent)."""
    out = process(df, salt)
    out.transactions.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).partitionBy("event_date").save(paths.transactions)
    out.quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        paths.quarantine
    )
    merge_insert_new(spark, out.id_map, paths.id_map, ID_MAP_KEYS)
    _log_counts(spark, paths)


# --------------------------------------------------------------- streaming
def make_microbatch_handler(spark: SparkSession, paths: SilverPaths, salt: str):
    """Fonction foreachBatch : process() puis MERGE (déduplication entre micro-batchs)."""

    def handle(batch: DataFrame, batch_id: int) -> None:
        out = process(rules.parse_kafka_transactions(batch), salt)
        out.transactions.persist()
        if not DeltaTable.isDeltaTable(spark, paths.transactions):
            out.transactions.write.format("delta").partitionBy("event_date").save(
                paths.transactions
            )
        else:
            DeltaTable.forPath(spark, paths.transactions).alias("t").merge(
                out.transactions.alias("s"), "t.transaction_id = s.transaction_id"
            ).whenNotMatchedInsertAll().execute()
        out.quarantine.write.format("delta").mode("append").option("mergeSchema", "true").save(
            paths.quarantine
        )
        merge_insert_new(spark, out.id_map, paths.id_map, ID_MAP_KEYS)
        logger.info("Micro-batch %d : %d lignes Silver", batch_id, out.transactions.count())
        out.transactions.unpersist()

    return handle


def run_stream(
    spark: SparkSession,
    settings: Settings,
    paths: SilverPaths,
    salt: str,
    timeout: float | None,
    available_now: bool,
) -> None:
    """Streaming Bronze -> Silver (Delta en source, foreachBatch en puits)."""
    source = spark.readStream.format("delta").load(
        settings.table_path("bronze", "transactions_raw")
    )
    writer = (
        source.writeStream.foreachBatch(make_microbatch_handler(spark, paths, salt))
        .option("checkpointLocation", settings.checkpoint_path("silver_transactions"))
        .queryName("silver_transactions")
    )
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime="5 seconds")
    )
    query = writer.start()
    deadline = time.monotonic() + timeout if timeout else None
    while query.isActive and (deadline is None or time.monotonic() < deadline):
        query.awaitTermination(10)
    if query.isActive:
        query.stop()
    _log_counts(spark, paths)


def _log_counts(spark: SparkSession, paths: SilverPaths) -> None:
    for name, path in (("transactions", paths.transactions), ("quarantine", paths.quarantine)):
        if DeltaTable.isDeltaTable(spark, path):
            logger.info(
                "silver.%s : %d lignes", name, spark.read.format("delta").load(path).count()
            )
    if DeltaTable.isDeltaTable(spark, paths.quarantine):
        reasons = (
            spark.read.format("delta")
            .load(paths.quarantine)
            .groupBy("_rejection_reason")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
        logger.info("Motifs de quarantaine : %s", {r[0]: r[1] for r in reasons})


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Silver transactions (batch ou streaming)")
    parser.add_argument("--mode", choices=["batch", "stream"], required=True)
    parser.add_argument("--timeout", type=float, default=None)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--n-accounts", type=int, default=0)
    args = parser.parse_args(argv)

    salt = get_pii_salt()
    paths = SilverPaths.from_settings(settings)
    spark = get_spark(f"silver-transactions-{args.mode}", with_kafka=False)
    try:
        if args.mode == "batch":
            n_accounts = args.n_accounts or count_accounts(settings)
            df = build_batch_input(spark, settings, n_accounts, settings.paysim_stream_from_step)
            run_batch(spark, df, paths, salt)
        else:
            run_stream(spark, settings, paths, salt, args.timeout, args.available_now)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
