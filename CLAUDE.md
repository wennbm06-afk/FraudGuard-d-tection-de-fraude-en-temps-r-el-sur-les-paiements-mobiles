# FraudGuard — contexte projet pour Claude Code

## Le projet
FraudGuard est un prototype académique (EMSI, 5e année IA & Data, module Processus Décisionnel Big Data)
de détection de fraude en temps réel sur des paiements mobiles. Il doit rester **fonctionnel, reproductible
et techniquement justifié**, sans viser une plateforme industrielle.

Sorties attendues : un score de fraude par transaction (en moins de 5 s), des alertes temps réel,
un cube analytique et un tableau de bord pour l'équipe risque.

## Architecture (Lambda organisée en médaillon) : à respecter
- **Bronze** : données brutes + `_ingestion_ts` + `_source` (paysim_csv | kafka_transactions | cdc_postgres). Aucune transformation métier.
- **Silver** : données nettoyées, typées, dédupliquées, validées par Great Expectations, identifiants pseudonymisés (SHA-256 salé).
- **Gold** : cube, features ML, scores, indicateurs. **Aucune PII en clair** (ni nom, ni e-mail, ni téléphone, ni numéro d'identité).
- **Couche batch** (nuit, Airflow) : recalcule Silver et Gold sur tout l'historique, rafraîchit le cube, réentraîne le modèle. Ses résultats font foi.
- **Couche speed** : Spark Structured Streaming lit le topic Kafka `transactions`, applique les mêmes règles que le batch et score avec le modèle MLflow portant l'alias `champion`.
- **Réconciliation** : `MERGE` Delta sur `transaction_id` dans `gold.fraud_scores` ; colonne `score_source` (`speed` | `batch`). Le batch remplace les scores provisoires pour les périodes clôturées.

## Règle d'or : aucune logique dupliquée
Le nettoyage, la validation et le feature engineering se trouvent **uniquement** dans `src/fraudguard/common/`
(fonctions pures `DataFrame -> DataFrame`), appelées à la fois par le batch et par le streaming.
Avant d'écrire une transformation, vérifie si elle existe déjà dans `common/`.

## Stack et versions (à épingler)
- Python 3.11, Java 17, **Apache Spark 3.5.x** (PySpark), **delta-spark 3.2.x** (compatible Spark 3.5)
- Packages Spark : `io.delta:delta-spark_2.12`, `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.x`,
  `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262` (S3A vers MinIO)
- Kafka en mode KRaft (sans ZooKeeper), Kafka Connect + Debezium 2.x (connecteur PostgreSQL), PostgreSQL 16 avec `wal_level=logical`
- MinIO (bucket `lakehouse`), Great Expectations (version épinglée, API 1.x), Airflow 2.x (LocalExecutor),
  MLflow (backend PostgreSQL, artefacts dans MinIO), Superset, Prometheus, Grafana, OpenMetadata

## Contrainte matérielle : 16 Go de RAM
- Docker Compose avec des **profils** : `core`, `ml`, `orchestration`, `viz`, `gov`. Ne jamais tout lancer en même temps.
- OpenMetadata (profil `gov`) est le plus gourmand : à lancer seul, pour la démonstration du catalogue.
- Spark en mode `local[*]`, `spark.driver.memory=4g` au maximum, `spark.sql.shuffle.partitions=8`.
- Une seule instance PostgreSQL pour plusieurs bases (`bank` pour le CDC, `airflow`, `mlflow`, `superset`).
- Fixe des `mem_limit` sur chaque service.

## Arborescence
```
docker-compose.yml   .env.example   Makefile   pyproject.toml
docker/              # configs : postgres init, connect, prometheus, grafana, airflow Dockerfile
src/fraudguard/
  common/            # spark_session, config, schemas, rules (nettoyage), features, pii
  ingestion/         # generate_customers, producer, register_debezium, bronze_batch, bronze_stream
  silver/  gold/  ml/  speed/
quality/             # suites Great Expectations
dags/                # DAG Airflow
notebooks/           # exploration et démonstrations (pas de logique métier ici)
tests/               # pytest, avec une SparkSession locale en fixture
docs/                # architecture, dictionnaire de données, fiche de TP, registre RGPD
data/raw/            # PaySim CSV (gitignoré)
```

## Données
- PaySim (`data/raw/PS_20174392719_1491204439457_log.csv`) : step (1 step = 1 heure, 744 steps), type, amount,
  nameOrig, oldbalanceOrg, newbalanceOrig, nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud.
- Les fraudes PaySim n'apparaissent que sur TRANSFER et CASH_OUT. Taux d'environ 0,13 %.
- Les clients Faker (environ 100 000) sont reliés aux `nameOrig` de PaySim par une table de correspondance déterministe (seed fixe).
- Attention à la **fuite de données** : les colonnes de solde de PaySim rendent la fraude très facile à prédire.
  Documente-le et fais une évaluation avec et sans les features de solde.

## Conventions
- Configuration via variables d'environnement (`.env`), jamais de secret dans le code. Le sel de pseudonymisation vient de `PII_SALT`.
- Chaque script est exécutable (`python -m fraudguard.xxx`) et idempotent.
- Logs avec `logging`, pas de `print` dans `src/`.
- Typage, docstrings courtes en français, `ruff` pour le formatage.
- Après chaque étape : lancer les tests, montrer comment vérifier, mettre à jour `README.md` et `docs/`, puis proposer un message de commit.
- Ne passe pas à l'étape suivante sans que les critères de validation de l'étape en cours soient remplis.
- Si une version ou une API est incertaine (Great Expectations, Debezium, delta-spark), vérifie la documentation avant d'écrire le code.

## Répartition de l'équipe
- Wenn BOUKA : ingestion, lakehouse, qualité (Kafka, Debezium, Bronze, Silver, Great Expectations)
- Membre 2 : cube Spark SQL, features, ML, scoring temps réel
- Membre 3 : Airflow, MLflow, dashboards, monitoring, catalogue, RGPD
