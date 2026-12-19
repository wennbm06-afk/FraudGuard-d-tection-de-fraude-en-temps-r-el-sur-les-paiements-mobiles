"""Serveur MLflow sur l'hôte (repli si l'image Docker `mlflow` ne peut pas être construite).

Même backend PostgreSQL (base `mlflow`) et mêmes artefacts MinIO (s3://lakehouse/mlflow) que le
conteneur : les modèles enregistrés sont identiques. Identifiants lus dans `.env`.

    .\\tasks.ps1 mlflow-local      # http://127.0.0.1:5000
"""

import os
import subprocess
import sys
from pathlib import Path

from dotenv import dotenv_values

root = Path(__file__).resolve().parents[1]
env = dotenv_values(root / ".env")
os.environ.update(
    MLFLOW_S3_ENDPOINT_URL=env.get("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
    AWS_ACCESS_KEY_ID=env["MINIO_ROOT_USER"],
    AWS_SECRET_ACCESS_KEY=env["MINIO_ROOT_PASSWORD"],
)
backend = f"postgresql://{env['POSTGRES_USER']}:{env['POSTGRES_PASSWORD']}@127.0.0.1:5432/mlflow"
mlflow = Path(sys.executable).with_name("mlflow.exe" if os.name == "nt" else "mlflow")
cmd = [
    str(mlflow),
    "server",
    "--backend-store-uri",
    backend,
    "--artifacts-destination",
    "s3://lakehouse/mlflow",
    "--serve-artifacts",
    "--host",
    "127.0.0.1",
    "--port",
    "5000",
]
sys.exit(subprocess.call(cmd))
