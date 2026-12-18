"""Gold KPI : gold/kpi_daily à partir de gold/fraud_scores.

Par jour : transactions scorées, fraudes réelles, fraudes détectées (vrais positifs), montant
bloqué (prédiction = 1), faux positifs, rappel, précision, latence p50/p95 (scores speed).

    python -m fraudguard.gold.kpi
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.config import Settings, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)


def compute_kpi(scores: DataFrame) -> DataFrame:
    """Agrégation quotidienne (fonction pure)."""
    latency = F.col("scored_ts").cast("double") - F.col("event_ts").cast("double")
    speed_latency = F.when(F.col("score_source") == "speed", latency)
    tp = (F.col("prediction") == 1) & (F.col("is_fraud") == 1)
    fp = (F.col("prediction") == 1) & (F.col("is_fraud") == 0)
    return (
        scores.groupBy("event_date")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("is_fraud").alias("nb_frauds"),
            F.sum(tp.cast("int")).alias("frauds_detected"),
            F.sum(fp.cast("int")).alias("false_positives"),
            F.round(F.sum(F.when(F.col("prediction") == 1, F.col("amount"))), 2).alias(
                "blocked_amount"
            ),
            F.round(F.sum(F.when(F.col("is_fraud") == 1, F.col("amount"))), 2).alias(
                "fraud_amount"
            ),
            F.percentile_approx(speed_latency, 0.5).alias("latency_p50_s"),
            F.percentile_approx(speed_latency, 0.95).alias("latency_p95_s"),
            F.sum((F.col("decision") == "BLOCK").cast("int")).alias("nb_blocked"),
            F.sum((F.col("decision") == "REVIEW").cast("int")).alias("nb_review"),
            F.sum((F.col("score_source") == "batch").cast("int")).alias("batch_scores"),
            F.sum((F.col("score_source") == "speed").cast("int")).alias("speed_scores"),
        )
        .withColumn(
            "detection_rate",
            F.round(F.col("frauds_detected") / F.greatest(F.col("nb_frauds"), F.lit(1)), 4),
        )
        .withColumn(
            "precision",
            F.round(
                F.col("frauds_detected")
                / F.greatest(F.col("frauds_detected") + F.col("false_positives"), F.lit(1)),
                4,
            ),
        )
        .orderBy("event_date")
    )


def run(spark: SparkSession, settings: Settings) -> DataFrame:
    """Calcule et écrit gold/kpi_daily (overwrite)."""
    scores = spark.read.format("delta").load(settings.table_path("gold", "fraud_scores"))
    kpi = compute_kpi(scores)
    path = settings.table_path("gold", "kpi_daily")
    kpi.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    for row in spark.read.format("delta").load(path).orderBy("event_date").collect():
        logger.info("%s", row.asDict())
    return kpi


def main() -> None:
    """Point d'entrée."""
    setup_logging()
    spark = get_spark("gold-kpi", with_kafka=False)
    try:
        run(spark, get_settings())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
