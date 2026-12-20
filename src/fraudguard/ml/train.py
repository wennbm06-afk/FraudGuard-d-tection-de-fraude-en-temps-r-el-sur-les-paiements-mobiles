"""Entraînement Spark MLlib + suivi MLflow + registry (alias `champion`).

Grille : 3 modèles (LogisticRegression de référence, RandomForest, GBT) x 2 stratégies de
déséquilibre (poids de classe, sous-échantillonnage) x 2 jeux de features (avec / sans soldes
PaySim, pour mesurer la fuite de données). Découpage TEMPOREL (train = 80 % les plus anciens).
Le champion est choisi parmi les modèles SANS soldes (les soldes PaySim trahissent la fraude).

    python -m fraudguard.ml.train                          # grille complète
    python -m fraudguard.ml.train --models gbt --sample 0.3
"""

from __future__ import annotations

import argparse
import json
import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path

import mlflow
import mlflow.spark
import numpy as np
from mlflow import MlflowClient
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from fraudguard.common.config import get_settings
from fraudguard.common.features import CATEGORICAL_FEATURES, feature_columns
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark
from fraudguard.ml.feedback import apply_feedback, load_analyst_labels
from fraudguard.ml.registry import MODEL_NAME, configure_mlflow, promote_if_better, use_experiment

logger = logging.getLogger(__name__)

TARGET_PRECISION = 0.90
UNDERSAMPLE_RATIO = 20  # non-fraudes gardées par fraude


ANALYST_LABELS = {"n": 0}  # tracé dans les paramètres MLflow de chaque run


def build_pipeline(model_name: str, with_balance: bool, weighted: bool) -> Pipeline:
    """Indexation + one-hot des catégories, assemblage, classifieur."""
    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_FEATURES
    ]
    encoder = OneHotEncoder(
        inputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES],
        outputCols=[f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=feature_columns(with_balance) + [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        outputCol="features",
        handleInvalid="keep",
    )
    common = {"labelCol": "label", "featuresCol": "features"}
    weight = {"weightCol": "class_weight"} if weighted else {}
    if model_name == "lr":
        clf = LogisticRegression(maxIter=50, regParam=0.01, **common, **weight)
    elif model_name == "rf":
        clf = RandomForestClassifier(numTrees=60, maxDepth=8, seed=42, **common, **weight)
    else:
        clf = GBTClassifier(maxIter=40, maxDepth=5, seed=42, **common, **weight)
    return Pipeline(stages=[*indexers, encoder, assembler, clf])


def prepare_features(df: DataFrame) -> DataFrame:
    """Label, valeurs manquantes à 0, catégories non nulles (commun entraînement / scoring)."""
    numeric = feature_columns(with_balance=True)
    df = df.withColumn("label", F.col("is_fraud").cast("double")).fillna(0.0, subset=numeric)
    for c in CATEGORICAL_FEATURES:
        df = df.withColumn(c, F.coalesce(F.col(c).cast("string"), F.lit("inconnu")))
    return df


def prepare(df: DataFrame) -> DataFrame:
    """prepare_features + poids de classe (inverse de la fréquence), pour l'entraînement."""
    return add_class_weight(prepare_features(df))


def add_class_weight(df: DataFrame) -> DataFrame:
    """Poids de classe inverse de la fréquence (après rétroaction des analystes)."""
    rate = df.agg(F.avg("label")).first()[0] or 1e-6
    return df.withColumn(
        "class_weight", F.when(F.col("label") == 1, 0.5 / rate).otherwise(0.5 / (1 - rate))
    )


def temporal_split(df: DataFrame, train_share: float = 0.8) -> tuple[DataFrame, DataFrame]:
    """Train = transactions les plus anciennes, test = les plus récentes (pas d'aléatoire)."""
    cutoff = df.select(
        F.percentile_approx(F.col("event_ts").cast("long"), train_share).alias("c")
    ).first()["c"]
    ts = F.col("event_ts").cast("long")
    return df.where(ts < cutoff), df.where(ts >= cutoff)


def undersample(df: DataFrame, ratio: int = UNDERSAMPLE_RATIO, seed: int = 42) -> DataFrame:
    """Garde toutes les fraudes et `ratio` non-fraudes par fraude (tirage aléatoire)."""
    n_fraud = df.where("label = 1").count()
    n_legit = df.where("label = 0").count()
    fraction = min(1.0, ratio * max(n_fraud, 1) / max(n_legit, 1))
    return df.sampleBy("label", fractions={0.0: fraction, 1.0: 1.0}, seed=seed)


@dataclass
class Evaluation:
    """Métriques d'évaluation au seuil choisi."""

    auc_pr: float
    threshold: float
    precision: float
    recall: float
    recall_at_target_precision: float
    tp: int
    fp: int
    tn: int
    fn: int


def evaluate(predictions: DataFrame) -> tuple[Evaluation, np.ndarray, np.ndarray]:
    """AUC-PR, seuil (rappel max. à précision >= 90 %, sinon F1 max.), matrice de confusion."""
    pdf = predictions.select(vector_to_array("probability")[1].alias("score"), "label").toPandas()
    scores, labels = pdf["score"].to_numpy(), pdf["label"].to_numpy()
    order = np.argsort(-scores)
    s, y = scores[order], labels[order]
    tp = np.cumsum(y)
    fp = np.cumsum(1 - y)
    positives = max(y.sum(), 1)
    precision = tp / np.maximum(tp + fp, 1)
    recall = tp / positives
    # AUC-PR (précision moyenne)
    auc_pr = float(np.sum(np.diff(np.concatenate([[0.0], recall])) * precision))
    ok = precision >= TARGET_PRECISION
    if ok.any():
        idx = int(np.argmax(np.where(ok, recall, -1)))
    else:
        f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-12)
        idx = int(np.argmax(f1))
    threshold = float(s[idx])
    pred = scores >= threshold
    ev = Evaluation(
        auc_pr=auc_pr,
        threshold=threshold,
        precision=float(precision[idx]),
        recall=float(recall[idx]),
        recall_at_target_precision=float(recall[ok].max()) if ok.any() else 0.0,
        tp=int((pred & (labels == 1)).sum()),
        fp=int((pred & (labels == 0)).sum()),
        tn=int((~pred & (labels == 0)).sum()),
        fn=int((~pred & (labels == 1)).sum()),
    )
    return ev, precision, recall


def _log_pr_curve(precision: np.ndarray, recall: np.ndarray, title: str) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(5, 4))
    ax.plot(recall, precision)
    ax.axhline(TARGET_PRECISION, linestyle="--", linewidth=0.8)
    ax.set_xlabel("Rappel")
    ax.set_ylabel("Précision")
    ax.set_title(title)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "pr_curve.png"
        fig.savefig(path, dpi=110, bbox_inches="tight")
        mlflow.log_artifact(str(path))
    plt.close(fig)


def train_one(
    train: DataFrame, test: DataFrame, model: str, imbalance: str, with_balance: bool
) -> tuple[str, Evaluation, PipelineModel]:
    """Entraîne, évalue et trace un modèle dans MLflow ; renvoie (run_id, éval, modèle)."""
    name = f"{model}-{imbalance}-{'avec' if with_balance else 'sans'}_soldes"
    data = undersample(train) if imbalance == "undersample" else train
    with mlflow.start_run(run_name=name) as run:
        mlflow.log_params(
            {
                "model": model,
                "imbalance": imbalance,
                "with_balance_features": with_balance,
                "features": ",".join(feature_columns(with_balance) + CATEGORICAL_FEATURES),
                "train_rows": data.count(),
                "test_rows": test.count(),
                "target_precision": TARGET_PRECISION,
                "analyst_labels": ANALYST_LABELS["n"],
            }
        )
        fitted = build_pipeline(model, with_balance, imbalance == "weights").fit(data)
        ev, precision, recall = evaluate(fitted.transform(test))
        mlflow.log_metrics({k: float(v) for k, v in ev.__dict__.items()})
        mlflow.log_dict(
            {"tp": ev.tp, "fp": ev.fp, "tn": ev.tn, "fn": ev.fn}, "confusion_matrix.json"
        )
        _log_pr_curve(precision, recall, name)
        mlflow.spark.log_model(fitted, "model")
        logger.info("%s : AUC-PR=%.4f seuil=%.3f %s", name, ev.auc_pr, ev.threshold, ev)
        return run.info.run_id, ev, fitted


def champion_on_test(client: MlflowClient, test: DataFrame) -> float | None:
    """AUC-PR du champion actuel sur le jeu de test du candidat (None s'il est indisponible)."""
    from fraudguard.ml.scoring import load_champion  # import tardif : scoring utilise train

    try:
        loaded = load_champion(client)
    except Exception as exc:  # noqa: BLE001 - premier entraînement ou artefact illisible
        logger.warning("Champion non réévalué (%s)", exc)
        return None
    auc_pr = evaluate(loaded.model.transform(test))[0].auc_pr
    logger.info("Champion version %s sur ce jeu de test : AUC-PR=%.4f", loaded.version, auc_pr)
    return auc_pr


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée : grille d'expériences, enregistrement et promotion du meilleur."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Entraînement FraudGuard")
    parser.add_argument("--models", default="lr,rf,gbt")
    parser.add_argument("--imbalance", default="weights,undersample")
    parser.add_argument("--balance", default="sans,avec", help="jeux de features à comparer")
    parser.add_argument("--sample", type=float, default=1.0, help="fraction des données")
    parser.add_argument("--results", default="docs/ml_results.json")
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_mlflow(settings)
    use_experiment()
    spark = get_spark("ml-train", with_kafka=False)
    try:
        df = spark.read.format("delta").load(settings.table_path("gold", "features"))
        if args.sample < 1.0:
            df = df.sample(fraction=args.sample, seed=42)
        labels = load_analyst_labels(spark, settings.pg_dsn(settings.pg_analytics_db))
        df = add_class_weight(apply_feedback(prepare_features(df), labels))
        n_feedback = labels.count() if labels is not None else 0
        logger.info("Étiquettes corrigées par les analystes : %d", n_feedback)
        ANALYST_LABELS["n"] = n_feedback
        # Seules les colonnes du modèle sont mises en cache (mémoire limitée)
        used = [*feature_columns(with_balance=True), *CATEGORICAL_FEATURES, "label", "class_weight"]
        train, test = (part.select(*used) for part in temporal_split(df))
        train.cache()
        test.cache()
        logger.info("Train : %d lignes, test : %d lignes", train.count(), test.count())

        results = []
        for with_balance in [b == "avec" for b in args.balance.split(",")]:
            for model in args.models.split(","):
                for imbalance in args.imbalance.split(","):
                    run_id, ev, _ = train_one(train, test, model, imbalance, with_balance)
                    results.append(
                        {
                            "run_id": run_id,
                            "model": model,
                            "imbalance": imbalance,
                            "with_balance": with_balance,
                            **ev.__dict__,
                        }
                    )
        Path(args.results).parent.mkdir(parents=True, exist_ok=True)
        Path(args.results).write_text(json.dumps(results, indent=2), encoding="utf-8")

        honest = [r for r in results if not r["with_balance"]] or results
        best = max(honest, key=lambda r: r["auc_pr"])
        client = MlflowClient()
        version = mlflow.register_model(f"runs:/{best['run_id']}/model", MODEL_NAME).version
        client.set_model_version_tag(MODEL_NAME, version, "threshold", str(best["threshold"]))
        client.set_model_version_tag(MODEL_NAME, version, "with_balance", str(best["with_balance"]))
        promote_if_better(
            client, version, best["auc_pr"], current_metric=champion_on_test(client, test)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
