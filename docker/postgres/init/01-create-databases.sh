#!/bin/sh
# Crée les bases applicatives sur l'instance PostgreSQL unique (exécuté au premier démarrage uniquement).
set -eu

for db in bank airflow mlflow superset analytics; do
  echo "Création de la base ${db}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
	SELECT 'CREATE DATABASE ${db} OWNER ${POSTGRES_USER}'
	WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${db}')\gexec
EOSQL
done

# La base bank est la source CDC : publication logique pour Debezium (pgoutput).
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname bank <<-EOSQL
	ALTER USER ${POSTGRES_USER} WITH REPLICATION;
EOSQL
