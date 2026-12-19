# Serveur MLflow : backend PostgreSQL, artefacts sur MinIO (S3).
FROM python:3.11-slim-bookworm

RUN pip install --no-cache-dir \
      mlflow==2.19.0 \
      psycopg2-binary==2.9.10 \
      boto3==1.35.90 \
      sqlalchemy==2.0.36  # MLflow 2.19 incompatible avec SQLAlchemy 2.1

EXPOSE 5000
