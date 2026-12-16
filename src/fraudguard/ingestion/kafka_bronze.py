"""Ingestion Kafka -> Bronze Delta, partagée par bronze_stream et bronze_cdc (Debezium).

Garanties : Kafka est rejoué depuis les offsets du checkpoint (at-least-once côté source) et le
puits Delta enregistre l'identifiant de chaque micro-batch dans son journal de transactions : un
micro-batch rejoué après une panne n'est pas réécrit. Résultat de bout en bout : exactly-once dans
la table Bronze (hors doublons déjà présents dans le topic, traités en Silver).
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from fraudguard.common.config import Settings

logger = logging.getLogger(__name__)


def kafka_raw_columns(df: DataFrame, source: str) -> DataFrame:
    """Colonnes Bronze d'un DataFrame source Kafka : valeur brute + métadonnées, sans parsing."""
    return df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("_ingestion_ts"),
        F.lit(source).alias("_source"),
        F.current_date().alias("_ingestion_date"),
    )


def read_kafka(
    spark: SparkSession,
    settings: Settings,
    topics: list[str],
    max_offsets_per_trigger: int | None = None,
) -> DataFrame:
    """Flux Kafka brut depuis le début des topics (le checkpoint prend le relais ensuite)."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    return reader.load()


def start_kafka_to_delta(
    spark: SparkSession,
    settings: Settings,
    *,
    topics: list[str],
    source: str,
    table_path: str,
    checkpoint: str,
    trigger_seconds: int = 2,
    available_now: bool = False,
    max_offsets_per_trigger: int | None = 50_000,
    query_name: str | None = None,
) -> StreamingQuery:
    """Démarre une requête de streaming Kafka -> Delta (append, partition par date d'ingestion).

    `available_now` traite tout ce qui est disponible puis s'arrête (mode batch, pour Airflow).
    """
    df = kafka_raw_columns(read_kafka(spark, settings, topics, max_offsets_per_trigger), source)
    writer = (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .partitionBy("_ingestion_date")
        .queryName(query_name or source)
    )
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    )
    query = writer.start(table_path)
    logger.info(
        "Flux %s démarré : %s -> %s (checkpoint %s)", query.name, topics, table_path, checkpoint
    )
    return query
