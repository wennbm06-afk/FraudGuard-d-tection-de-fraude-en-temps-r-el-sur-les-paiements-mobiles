"""Bronze batch : CSV PaySim -> bronze/paysim_raw (Delta, partitionné par jour de simulation).

Aucune règle métier : schéma explicite, colonnes techniques ajoutées, rien n'est filtré.
Idempotent : chaque exécution réécrit entièrement la table (overwrite).

    python -m fraudguard.ingestion.bronze_batch
    python -m fraudguard.ingestion.bronze_batch --csv data/raw/paysim_sample.csv
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.schemas import PAYSIM_CSV_SCHEMA
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

SOURCE = "paysim_csv"
TABLE = "paysim_raw"
STEPS_PER_DAY = 24


def read_paysim(spark: SparkSession, csv_path: str) -> DataFrame:
    """Lit le CSV PaySim avec le schéma explicite (pas d'inférence ; lignes illisibles -> null)."""
    return (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(PAYSIM_CSV_SCHEMA)
        .csv(csv_path)
    )


def to_bronze(df: DataFrame) -> DataFrame:
    """Ajoute les colonnes techniques Bronze et la colonne de partition `day` (0 à 30)."""
    return df.select(
        "*",
        F.current_timestamp().alias("_ingestion_ts"),
        F.lit(SOURCE).alias("_source"),
        F.col("_metadata.file_name").alias("_file_name"),
        # step 1..24 -> jour 0, step 25..48 -> jour 1, ... (1 step = 1 heure)
        F.floor((F.col("step") - 1) / STEPS_PER_DAY).cast("int").alias("day"),
    )


def write_bronze(df: DataFrame, path: str) -> None:
    """Écrit (en remplaçant) la table Delta partitionnée par jour."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("day")
        .save(path)
    )


def run(spark: SparkSession, csv_path: str, table_path: str) -> int:
    """Charge le CSV dans Bronze et renvoie le nombre de lignes de la table."""
    logger.info("Lecture de %s", csv_path)
    write_bronze(to_bronze(read_paysim(spark, csv_path)), table_path)
    count = spark.read.format("delta").load(table_path).count()
    logger.info("%s : %d lignes écrites dans %s", TABLE, count, table_path)
    return count


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Bronze batch PaySim")
    parser.add_argument("--csv", default=settings.paysim_csv)
    parser.add_argument("--table-path", default=settings.table_path("bronze", TABLE))
    args = parser.parse_args(argv)

    spark = get_spark("bronze-batch", with_kafka=False)
    try:
        run(spark, args.csv, args.table_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
