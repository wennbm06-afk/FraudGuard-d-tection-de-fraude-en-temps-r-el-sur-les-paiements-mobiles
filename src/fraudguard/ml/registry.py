"""Registry MLflow : enregistrement des candidats et promotion de l'alias `champion`."""

from __future__ import annotations

import logging
import os

import mlflow
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

logger = logging.getLogger(__name__)

MODEL_NAME = "fraudguard-model"
CHAMPION = "champion"
METRIC = "auc_pr"
EXPERIMENT = "fraudguard-direct"
# Artefacts écrits directement dans MinIO par le client (boto3) : bien plus rapide sous Windows
# que le proxy d'artefacts du serveur MLflow (waitress), qui prenait ~5 min par modèle.
ARTIFACT_LOCATION = "s3://lakehouse/mlflow-direct"


def disable_s3_expect_continue() -> None:
    """Désactive l'en-tête `Expect: 100-continue` de botocore pour les envois vers MinIO.

    Avec cet en-tête, chaque PutObject attendait ~20 s (réponse 100-continue mal interprétée par
    urllib3 : `HeaderParsingError`) ; sans lui, ~0,1 s. Sans effet sur les clients déjà créés.
    """
    import botocore.handlers as handlers

    handlers.BUILTIN_HANDLERS[:] = [
        h for h in handlers.BUILTIN_HANDLERS if h[1] is not handlers.add_expect_header
    ]


def configure_mlflow(settings) -> None:  # noqa: ANN001 - Settings (import circulaire évité)
    """URI de suivi + accès S3 (MinIO) pour lire/écrire les artefacts des modèles."""
    disable_s3_expect_continue()
    os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", settings.minio_endpoint)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", settings.minio_access_key)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", settings.minio_secret_key)
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)


def use_experiment() -> None:
    """Expérience dont les artefacts sont stockés directement sur MinIO (créée si besoin)."""
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT, artifact_location=ARTIFACT_LOCATION)
    mlflow.set_experiment(EXPERIMENT)


def champion_metric(client: MlflowClient, name: str = MODEL_NAME) -> tuple[str | None, float]:
    """(version, AUC-PR) du champion actuel, ou (None, -1) s'il n'y en a pas."""
    try:
        version = client.get_model_version_by_alias(name, CHAMPION)
    except MlflowException:
        return None, -1.0
    run = client.get_run(version.run_id)
    return version.version, float(run.data.metrics.get(METRIC, -1.0))


def promote_if_better(
    client: MlflowClient,
    version: str,
    candidate_metric: float,
    name: str = MODEL_NAME,
    current_metric: float | None = None,
) -> bool:
    """Pose l'alias champion sur `version` seulement si son AUC-PR dépasse celle du champion.

    `current_metric` : AUC-PR du champion recalculée sur le jeu de test du candidat ; à défaut,
    celle de son propre run (comparable seulement si les données sont les mêmes).
    """
    current_version, recorded_metric = champion_metric(client, name)
    if current_metric is None:
        current_metric = recorded_metric
    if candidate_metric > current_metric:
        client.set_registered_model_alias(name, CHAMPION, version)
        logger.info(
            "Promotion : version %s champion (AUC-PR %.4f > %.4f, ancien champion %s)",
            version,
            candidate_metric,
            current_metric,
            current_version,
        )
        return True
    logger.info(
        "Pas de promotion : AUC-PR %.4f <= champion %s (%.4f)",
        candidate_metric,
        current_version,
        current_metric,
    )
    return False
