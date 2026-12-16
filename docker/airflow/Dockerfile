# Airflow 2.10 (LocalExecutor) capable d'exécuter les jobs Spark FraudGuard en mode local.
FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
# Mêmes versions que pyproject.toml (pas de -e : le code est monté en volume et ajouté au PYTHONPATH).
RUN pip install --no-cache-dir \
      pyspark==3.5.5 \
      delta-spark==3.2.1 \
      confluent-kafka==2.6.1 \
      faker==33.1.0 \
      "psycopg[binary]==3.2.3" \
      great_expectations==1.3.0 \
      mlflow==2.19.0 \
      prometheus-client==0.21.1 \
      python-dotenv==1.0.1

# Le package fraudguard est monté sur /opt/fraudguard (voir docker-compose.yml).
ENV PYTHONPATH=/opt/fraudguard/src
