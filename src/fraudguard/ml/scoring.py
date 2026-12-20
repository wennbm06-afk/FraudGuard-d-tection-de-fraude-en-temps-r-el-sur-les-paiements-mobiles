"""Scoring partagé speed / batch et écriture réconciliée dans gold/fraud_scores.

Règle de réconciliation (MERGE sur transaction_id) :
- score `batch` : remplace toujours le score existant (le batch fait foi) ;
- score `speed` : n'est inséré que si la transaction n'a pas encore de score, et ne remplace
  qu'un score `speed` ; il n'écrase JAMAIS un score `batch` ;
- score `batch` orphelin (transaction absente du recalcul complet) : supprimé par la couche batch.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import mlflow
from delta.tables import DeltaTable
from mlflow import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.business_rules import Rule, Watchlists, apply_rules
from fraudguard.ml.explain import Explainer, add_top_factors
from fraudguard.ml.registry import CHAMPION, MODEL_NAME

logger = logging.getLogger(__name__)

SCORE_COLUMNS = [
    "transaction_id",
    "account_key",
    "dest_key",
    "event_ts",
    "event_date",
    "type",
    "amount",
    "channel",
    "location",
    "is_fraud",
    "score",
    "prediction",
    "decision",
    "decision_reason",
    "rule_hits",
    "top_factors",
    "score_source",
    "model_version",
    "scored_ts",
]


@dataclass
class LoadedModel:
    """Modèle champion chargé depuis le registry, avec son seuil de décision."""

    model: PipelineModel
    version: str
    threshold: float
    with_balance: bool = False


def load_champion(client: MlflowClient | None = None) -> LoadedModel:
    """Charge models:/fraudguard-model@champion et son seuil (tag `threshold`)."""
    client = client or MlflowClient()
    mv = client.get_model_version_by_alias(MODEL_NAME, CHAMPION)
    model = mlflow.spark.load_model(f"models:/{MODEL_NAME}@{CHAMPION}")
    threshold = float(mv.tags.get("threshold", 0.5))
    logger.info("Champion chargé : version %s, seuil %.3f", mv.version, threshold)
    with_balance = mv.tags.get("with_balance", "False") == "True"
    return LoadedModel(model, mv.version, threshold, with_balance)


def champion_version(client: MlflowClient | None = None) -> str:
    """Version actuellement pointée par l'alias champion (pour le rechargement à chaud)."""
    client = client or MlflowClient()
    return client.get_model_version_by_alias(MODEL_NAME, CHAMPION).version


def prepare_for_model(df: DataFrame) -> DataFrame:
    """Mêmes préparations qu'à l'entraînement (valeurs manquantes, catégories)."""
    from fraudguard.ml.train import prepare_features

    return prepare_features(df)


def score(
    features: DataFrame,
    loaded: LoadedModel,
    source: str,
    rules: list[Rule] | None = None,
    lists: Watchlists | None = None,
    explainer: Explainer | None = None,
) -> DataFrame:
    """Modèle (score = P(fraude)), facteurs explicatifs, puis règles métier -> décision."""
    scored = loaded.model.transform(prepare_for_model(features)).withColumn(
        "score", vector_to_array("probability")[1]
    )
    scored = add_top_factors(scored, explainer)
    scored = apply_rules(scored, rules or [], loaded.threshold, lists=lists)
    return scored.select(
        "transaction_id",
        "account_key",
        "dest_key",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        "type",
        "amount",
        "channel",
        "location",
        F.col("is_fraud").cast("int").alias("is_fraud"),
        "score",
        (F.col("score") >= F.lit(loaded.threshold)).cast("int").alias("prediction"),
        "decision",
        "decision_reason",
        "rule_hits",
        "top_factors",
        F.lit(source).alias("score_source"),
        F.lit(loaded.version).alias("model_version"),
        F.current_timestamp().alias("scored_ts"),
    )


def merge_scores(
    spark: SparkSession,
    scores: DataFrame,
    path: str,
    orphans_before: date | None = None,
    dates: set[date] | None = None,
) -> None:
    """MERGE réconcilié dans gold/fraud_scores (voir la règle en tête de module).

    `orphans_before` (recalcul batch complet uniquement) : supprime les scores `batch` antérieurs
    à cette date dont la transaction n'est plus dans `scores`. Les scores `speed` sont conservés.
    `dates` (speed) : jours présents dans `scores`, pour ne lire que ces partitions de la table.
    """
    scores = scores.select(*SCORE_COLUMNS)
    if not DeltaTable.isDeltaTable(spark, path):
        scores.write.format("delta").partitionBy("event_date").save(path)
        return
    condition = "t.transaction_id = s.transaction_id"
    if dates is not None:
        days = ", ".join(f"DATE'{d}'" for d in sorted(dates))
        condition += f" AND t.event_date IN ({days})"
    merge = DeltaTable.forPath(spark, path).alias("t").merge(scores.alias("s"), condition)
    # La condition sur s.score_source rend la règle explicite et testable.
    merge = merge.whenMatchedUpdateAll(
        condition="s.score_source = 'batch' OR t.score_source = 'speed'"
    ).whenNotMatchedInsertAll()
    if orphans_before is not None:
        merge = merge.whenNotMatchedBySourceDelete(
            condition=f"t.score_source = 'batch' AND t.event_date < DATE'{orphans_before}'"
        )
    merge.execute()
