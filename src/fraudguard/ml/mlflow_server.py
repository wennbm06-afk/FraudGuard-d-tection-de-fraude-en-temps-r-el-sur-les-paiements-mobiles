"""Serveur MLflow local (alternative légère au conteneur du profil `ml`).

Backend : base PostgreSQL `mlflow` ; artefacts : s3://lakehouse/mlflow (MinIO), servis
par le serveur (`--serve-artifacts`), donc les clients n'ont besoin d'aucun identifiant S3.

    python -m fraudguard.ml.mlflow_server
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from urllib.parse import quote

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging

logger = logging.getLogger(__name__)


def main() -> None:
    """Lance `mlflow server` avec la configuration issue des variables d'environnement."""
    setup_logging()
    s = get_settings()
    env = dict(os.environ)
    env["MLFLOW_S3_ENDPOINT_URL"] = s.minio_endpoint
    env["AWS_ACCESS_KEY_ID"] = s.minio_access_key
    env["AWS_SECRET_ACCESS_KEY"] = s.minio_secret_key
    backend = (
        f"postgresql://{quote(s.pg_user)}:{quote(s.pg_password)}@{s.pg_host}:{s.pg_port}/mlflow"
    )
    cmd = [
        sys.executable, "-m", "mlflow", "server",
        "--backend-store-uri", backend,
        "--artifacts-destination", "s3://lakehouse/mlflow",
        "--serve-artifacts",
        "--host", "127.0.0.1", "--port", "5000",
    ]  # fmt: skip
    if os.name != "nt":  # sous Windows, MLflow utilise waitress (pas d'option --workers)
        cmd += ["--workers", "1"]
    logger.info("Démarrage de MLflow sur http://127.0.0.1:5000 (artefacts s3://lakehouse/mlflow)")
    raise SystemExit(subprocess.call(cmd, env=env))


if __name__ == "__main__":
    main()
