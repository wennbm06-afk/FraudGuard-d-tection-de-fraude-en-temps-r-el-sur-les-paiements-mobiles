# FraudGuard : détection de fraude en temps réel sur les paiements mobiles

Prototype académique (EMSI, 5e année IA & Data, module Processus Décisionnel Big Data).
Architecture **Lambda organisée en médaillon** (Bronze, Silver, Gold) : Kafka, Debezium, Spark 3.5, Delta Lake 3.2,
MinIO, Great Expectations, MLflow, Airflow, Superset, Prometheus/Grafana, OpenMetadata.

Sorties : un score de fraude par transaction (en moins de 5 s), des alertes temps réel, un cube analytique et un tableau de bord.

> Contexte détaillé et règles de conception : [CLAUDE.md](CLAUDE.md). Plan de construction : [PROMPTS.md](PROMPTS.md).

## Prérequis
- Docker Desktop avec au moins 10 Go de RAM (Settings → Resources, ou `memory=10GB` dans `%USERPROFILE%\.wslconfig`)
- Python **3.11** et Java **17** (Spark 3.5 ne supporte pas Java 21+)
- Jeu de données PaySim (Kaggle, « Synthetic Financial Datasets For Fraud Detection ») déposé dans
  `data/raw/PS_20174392719_1491204439457_log.csv`

### Windows (natif, PowerShell)
```powershell
winget install --source winget Python.Python.3.11 EclipseAdoptium.Temurin.17.JDK
```
Spark sous Windows a aussi besoin de `winutils.exe` et `hadoop.dll` (Hadoop 3.3.x) dans `tools\hadoop\bin\`
(dossier gitignoré) :
```powershell
New-Item -ItemType Directory -Force tools\hadoop\bin
foreach ($f in 'winutils.exe','hadoop.dll') {
  curl.exe -sSfL -o "tools\hadoop\bin\$f" "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/$f"
}
```
Sans droits administrateur (UAC refusé), extraire le JDK dans le projet :
```powershell
msiexec /a OpenJDK17U-jdk_x64_windows_hotspot_*.msi /qn TARGETDIR="%CD%\tools\jdk-extract"
# puis déplacer ...\PFiles64\Eclipse Adoptium\jdk-17* vers tools\jdk-17
```
Derrière un antivirus ou un proxy qui inspecte le HTTPS, `tasks.ps1` fait utiliser à pip (`truststore`) et à Java
(`Windows-ROOT`) le magasin de certificats Windows.

`tasks.ps1` remplace le Makefile et positionne lui-même `JAVA_HOME` (JDK 17, `tools\jdk-17` en priorité), `HADOOP_HOME` et `PYSPARK_PYTHON`.

### Linux / macOS / WSL2
Python 3.11, Java 17 (`JAVA_HOME` défini) et `make` ; sous Ubuntu : `bash scripts/setup_wsl.sh`.

## Démarrage rapide
| Windows (PowerShell) | Linux / WSL2 | Effet |
|---|---|---|
| `.\tasks.ps1 setup` | `make setup` | crée `.venv`, installe `fraudguard[dev]`, crée `.env` |
| `.\tasks.ps1 test` | `make test` | tests pytest (SparkSession locale + Delta) |
| `.\tasks.ps1 lint` | `make lint` | ruff |
| `.\tasks.ps1 up-core` | `make up-core` | Kafka, Connect/Debezium, PostgreSQL, MinIO |
| `.\tasks.ps1 check` | `make check` | santé des services lancés + `docker stats` |
| `.\tasks.ps1 down` | `make down` | arrête tous les profils |

Après `setup`, remplacer dans `.env` toutes les valeurs `change-me` (sel `PII_SALT`, mots de passe, clés).

Le premier lancement de Spark télécharge les jars Delta (et, hors tests, Kafka et S3A) dans `~/.ivy2`.

## Infrastructure (Docker Compose par profils)
| Profil | Services | Ports hôte | `mem_limit` |
|---|---|---|---|
| `core` | Kafka 3.8 (KRaft), Kafka Connect + Debezium 2.7, PostgreSQL 16, MinIO (+ job `minio-init`) | 9092, 8083, 5432, 9000/9001 | ≈ 2,4 Go |
| `ui` | Kafka UI (optionnel) | 8085 | 0,4 Go |
| `ml` | MLflow 2.19 (backend Postgres, artefacts `s3://lakehouse/mlflow`) | 5000 | 0,5 Go |
| `orchestration` | Airflow 2.10 LocalExecutor (scheduler + webserver, Java 17 + PySpark) | 8080 | 1,8 Go |
| `viz` | Superset 4.1, Prometheus, Grafana | 8088, 9090, 3000 | 1,5 Go |
| `gov` | OpenMetadata 1.5 + Elasticsearch + Postgres dédié (**à lancer seul**) | 8585 | 2,8 Go |

Détails (choix, budget mémoire, image MinIO) : [docs/infrastructure.md](docs/infrastructure.md).

## Base bank et CDC (étape 2)
```powershell
.\.venv\Scripts\python -m fraudguard.ingestion.generate_customers          # 100 000 clients (idempotent)
.\.venv\Scripts\python -m fraudguard.ingestion.register_debezium           # connecteur Debezium
.\.venv\Scripts\python -m fraudguard.ingestion.generate_customers --updates --count 10 --interval 1
# Vérifier qu'une mise à jour arrive dans Kafka comme événement op='u' :
docker compose --env-file .env exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:29092 --topic bank.public.accounts --from-beginning --timeout-ms 20000 `
  | Select-String '"op":"u"'
```
Colonnes et marquage PII : [docs/data_dictionary.md](docs/data_dictionary.md).

## Producteur temps réel (étape 3)
```powershell
.\.venv\Scripts\python -m fraudguard.ingestion.producer --rate 500 --duration 60           # PaySim, steps >= 601
.\.venv\Scripts\python -m fraudguard.ingestion.producer --rate 200 --inject-anomalies 0.02 --loop
# Sans le CSV PaySim : échantillon synthétique (tests uniquement)
.\.venv\Scripts\python -m fraudguard.ingestion.paysim_sample --rows 300000
.\.venv\Scripts\python -m fraudguard.ingestion.producer --csv data/raw/paysim_sample.csv --rate 500 --duration 60
```
Le débit mesuré est affiché toutes les 10 s et exposé sur http://127.0.0.1:8000/metrics. Les messages sont
lisibles dans Kafka UI (`.\tasks.ps1 up-ui`, http://127.0.0.1:8085, topic `transactions`).

## Couche Bronze (étape 4)
```powershell
.\.venv\Scripts\python -m fraudguard.ingestion.bronze_batch                  # PaySim -> bronze/paysim_raw
.\.venv\Scripts\python -m fraudguard.ingestion.bronze_stream --timeout 120   # transactions -> bronze/transactions_raw
.\.venv\Scripts\python -m fraudguard.ingestion.bronze_cdc --available-now    # Debezium -> bronze/cdc_*
```
Tables, garanties (checkpoint + puits Delta idempotent) et résultats : [docs/lakehouse.md](docs/lakehouse.md).
Console MinIO : http://127.0.0.1:9001 (bucket `lakehouse`).

## Arborescence
```
docker-compose.yml   .env.example   Makefile   pyproject.toml
docker/              configs des services (postgres, connect, prometheus, grafana, airflow)
src/fraudguard/
  common/            config, spark_session, schemas, rules, features, pii (logique partagée batch/speed)
  ingestion/         générateur clients, producteur Kafka, Debezium, Bronze
  silver/ gold/ ml/ speed/
quality/             suites Great Expectations
dags/                DAG Airflow
notebooks/           exploration (pas de logique métier)
tests/               pytest
docs/                architecture, dictionnaire de données, fiche TP, registre RGPD
data/raw/            PaySim (gitignoré)
```

## Avancement
| Étape | Contenu | État |
|---|---|---|
| 0 | Initialisation du dépôt, config, SparkSession Delta | ✅ |
| 1 | Infrastructure Docker Compose | ✅ (profil core validé) |
| 2 | Clients Faker + CDC Debezium | ✅ |
| 3 | Producteur Kafka | ✅ sur échantillon synthétique (à rejouer sur PaySim) |
| 4 | Bronze | ✅ sur échantillon (comptage PaySim 6 362 620 à faire) |
| 5 | Silver + Great Expectations | à faire |
| 6 | Features + cube Gold | à faire |
| 7 | ML + MLflow | à faire |
| 8 | Speed + réconciliation | à faire |
| 9 | Airflow | à faire |
| 10 | Dashboards et supervision | à faire |
| 11 | Gouvernance et RGPD | à faire |
| 12 | Livrables | à faire |

## Configuration
Toute la configuration passe par des variables d'environnement (voir [.env.example](.env.example)),
lues par `src/fraudguard/common/config.py`. Aucun secret dans le code : le sel de pseudonymisation vient de `PII_SALT`.
