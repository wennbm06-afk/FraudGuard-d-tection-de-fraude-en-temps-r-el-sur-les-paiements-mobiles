"""Réconciliation Lambda : le batch rescore les périodes CLÔTURÉES et remplace les scores speed.

Une période est clôturée quand event_date < date du jour (UTC) - `--lag-days` (défaut 0, soit
tous les jours passés). Le MERGE (ml/scoring.merge_scores) garantit qu'un score speed
n'écrase jamais un score batch, et supprime les scores batch dont la transaction n'existe plus
dans gold/features (historique rechargé, par exemple).

    python -m fraudguard.gold.reconcile
"""

from __future__ import annotations

import argparse
import logging

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraudguard.common.business_rules import load_rules, load_watchlists
from fraudguard.common.config import Settings, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark
from fraudguard.ml.explain import build_explainer
from fraudguard.ml.registry import configure_mlflow
from fraudguard.ml.scoring import load_champion, merge_scores, score

logger = logging.getLogger(__name__)


def run(spark: SparkSession, settings: Settings, lag_days: int = 0) -> dict[str, int]:
    """Rescore gold.features des périodes clôturées et MERGE avec score_source='batch'."""
    # Date figée : la même borne sert au scoring, au MERGE et au contrôle final
    closed_before = spark.range(1).select(F.date_sub(F.current_date(), lag_days)).first()[0]
    features = spark.read.format("delta").load(settings.table_path("gold", "features"))
    closed = features.where(F.col("event_date") < closed_before)
    if closed.isEmpty():  # évite de purger tous les scores si les features sont vides
        raise RuntimeError("gold/features ne contient aucune période clôturée")
    dsn = settings.pg_dsn(settings.pg_analytics_db)
    loaded = load_champion()
    explainer = build_explainer(loaded.model, features, loaded.with_balance)
    scores = score(closed, loaded, "batch", load_rules(dsn), load_watchlists(dsn), explainer)
    path = settings.table_path("gold", "fraud_scores")
    merge_scores(spark, scores, path, orphans_before=closed_before)

    table = spark.read.format("delta").load(path)
    remaining_speed = table.where(
        (F.col("event_date") < closed_before) & (F.col("score_source") == "speed")
    ).count()
    stats = {
        "batch_scores": table.where("score_source = 'batch'").count(),
        "speed_scores": table.where("score_source = 'speed'").count(),
        "speed_on_closed_periods": remaining_speed,
    }
    logger.info("gold.fraud_scores après réconciliation : %s", stats)
    if remaining_speed:
        raise RuntimeError(f"{remaining_speed} scores speed subsistent sur des périodes closes")
    return stats


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Réconciliation batch des scores")
    parser.add_argument("--lag-days", type=int, default=0)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_mlflow(settings)
    spark = get_spark("gold-reconcile", with_kafka=False)
    try:
        if not DeltaTable.isDeltaTable(spark, settings.table_path("gold", "features")):
            raise SystemExit("gold/features absente : lancer fraudguard.gold.features")
        run(spark, settings, args.lag_days)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
