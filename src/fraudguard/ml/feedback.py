"""Boucle de rétroaction : les décisions des analystes deviennent des étiquettes d'entraînement.

Un dossier clôturé « fraude confirmée » force label = 1, « faux positif » force label = 0, quelle
que soit l'étiquette d'origine (PaySim ou inconnue pour les paiements temps réel). Le modèle
réentraîné la nuit apprend ainsi des corrections humaines.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

VERDICT_LABEL = {"CONFIRMED_FRAUD": 1.0, "FALSE_POSITIVE": 0.0}


def load_analyst_labels(spark: SparkSession, dsn: str) -> DataFrame | None:
    """(transaction_id, analyst_label) des dossiers clôturés ; None si aucun."""
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=3) as conn:
            rows = conn.execute(
                """SELECT transaction_id, status FROM cases
                   WHERE status IN ('CONFIRMED_FRAUD', 'FALSE_POSITIVE')"""
            ).fetchall()
    except Exception as exc:  # noqa: BLE001 - l'entraînement continue sans rétroaction
        logger.warning("Étiquettes des analystes indisponibles (%s)", exc)
        return None
    if not rows:
        return None
    return spark.createDataFrame(
        [(tx, VERDICT_LABEL[status]) for tx, status in rows],
        "transaction_id string, analyst_label double",
    )


def apply_feedback(df: DataFrame, labels: DataFrame | None) -> DataFrame:
    """Remplace `label` par la décision de l'analyste quand elle existe (colonne label_source)."""
    if labels is None:
        return df.withColumn("label_source", F.lit("paysim"))
    return (
        df.join(F.broadcast(labels), "transaction_id", "left")
        .withColumn(
            "label_source",
            F.when(F.col("analyst_label").isNotNull(), F.lit("analyste")).otherwise(
                F.lit("paysim")
            ),
        )
        .withColumn("label", F.coalesce(F.col("analyst_label"), F.col("label")))
        .drop("analyst_label")
    )
