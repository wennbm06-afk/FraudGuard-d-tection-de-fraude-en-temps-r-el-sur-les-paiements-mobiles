# FraudGuard : détection de fraude en temps réel sur les paiements mobiles

Prototype académique (EMSI, 5e année IA & Data, module Processus Décisionnel Big Data).
Architecture **Lambda organisée en médaillon** (Bronze, Silver, Gold) : Kafka, Debezium, Spark 3.5, Delta Lake 3.2,
MinIO, Great Expectations, MLflow, Airflow, Superset, Prometheus/Grafana, OpenMetadata.

Sorties : un score de fraude par transaction (en moins de 5 s), des alertes temps réel, un cube analytique et un tableau de bord.

> Contexte détaillé et règles de conception : [CLAUDE.md](CLAUDE.md). Plan de construction : [PROMPTS.md](PROMPTS.md).

## Prérequis
- Docker Desktop avec au moins 10 Go de RAM (Settings → Resources, ou `memory=10GB` dans `%USERPROFILE%\.wslconfig`)
- Python **3.11** et Java **17** (Spark 3.5 ne supporte pas Java 21+)
- Jeu de données PaySim ([Kaggle, « Synthetic Financial Datasets For Fraud Detection »](https://www.kaggle.com/datasets/ealaxi/paysim1)) déposé dans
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

## Lancer l'application complète (Windows, 8 à 16 Go de RAM)
Une fenêtre PowerShell par commande, dans cet ordre :
```powershell
.\tasks.ps1 up-core          # 1. PostgreSQL, Kafka, Kafka Connect/Debezium, MinIO
.\tasks.ps1 up-ml            # 2. MLflow (conteneur) ; si l'image ne se construit pas : .\tasks.ps1 mlflow-local
.\tasks.ps1 api              # 3. site + API : http://localhost:8070
.\tasks.ps1 speed            # 4. scoring temps réel (décision des paiements, ~1 min de démarrage)
.\tasks.ps1 expo             # 5. (optionnel) application mobile via Expo Go
```
Données (une fois, puis chaque nuit par Airflow) : `generate_customers`, `generate_bills`, puis la couche batch
(`bronze_batch` → `silver.transactions --mode batch` → `silver.quality` → `gold.features` → `gold.cube` →
`ml.train` → `gold.reconcile` → `gold.kpi` → `gold.serving`), détaillée dans les sections ci-dessous.
Un paiement n'est décidé que si l'étape 4 tourne ; sinon il reste « En cours d'analyse ».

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
.\.venv\Scripts\python -m fraudguard.ingestion.generate_bills              # factures du mois à payer (idempotent)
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

## Couche Silver et qualité (étape 5)
```powershell
.\.venv\Scripts\python -m fraudguard.silver.cdc
.\.venv\Scripts\python -m fraudguard.silver.transactions --mode batch
.\.venv\Scripts\python -m fraudguard.silver.quality      # rapport GX : quality/gx/uncommitted/data_docs/local_site/index.html
```
Détails : [docs/lakehouse.md](docs/lakehouse.md#silver--données-nettoyées-typées-dédupliquées-pseudonymisées).

## Application (équipe risque + client mobile)
```powershell
.\.venv\Scripts\python -m fraudguard.gold.serving          # export Gold -> PostgreSQL analytics
.\.venv\Scripts\python -m fraudguard.api --host 0.0.0.0    # http://127.0.0.1:8070  (API : /docs)
# ou : docker compose --profile core --profile app up -d
```
Comptes initiaux définis dans `.env` (`APP_ADMIN_*`, `APP_ANALYST_*`, `APP_CLIENT_*`).
- **Administrateur** : règles métier, utilisateurs (verrouillage, 2FA), journal d'audit, supervision.
- **Analyste** : tableau de bord temps réel, dossiers d'enquête, historique filtrable + export CSV, fiche
  transaction expliquée, comptes à risque, listes noire/blanche, cube OLAP, modèle, rapport imprimable.
- **Client** (PWA installable sur téléphone) : paiement et règlement des factures avec verdict en direct, historique, notifications
  (aussi en push), « Est-ce bien vous ? » sur les opérations retenues ou bloquées.
- **Tous** : connexion par passkey (empreinte, Face ID, Windows Hello) en plus du mot de passe + TOTP.

Push : `python -m fraudguard.api.services.push` génère `VAPID_PRIVATE_KEY` à copier dans `.env`. Passkeys et push
exigent HTTPS ou `localhost` : ouvrir **http://localhost:8070** sur le PC.

**Téléphone via Expo Go** (même Wi-Fi que le PC, port 8070 autorisé dans le pare-feu) :
```powershell
cd mobile; npm install; npx expo start --lan   # scanner le QR avec Expo Go (Android) ou l'appareil photo (iPhone)
```
L'application `mobile/` est une coque Expo (WebView) qui ouvre l'interface servie par l'API sur le PC
(`EXPO_PUBLIC_FRAUDGUARD_URL` pour une autre adresse) ; aucune logique métier n'y est dupliquée.

Détails : [docs/application.md](docs/application.md) · démonstration : [docs/scenario_demo.md](docs/scenario_demo.md).

## Livrables
[Rapport](docs/livrables/rapport_fraudguard.pdf) · [présentation](docs/livrables/presentation_fraudguard.pptx) ·
[vidéo de démonstration](docs/livrables/demo_fraudguard.mp4) · [fiche de contribution](docs/livrables/fiche_contribution.pdf) ·
[fiche de proposition](docs/livrables/fiche_proposition.md)

## Documentation
| Document | Contenu |
|---|---|
| [architecture.md](docs/architecture.md) | schéma Lambda en médaillon, choix contre Kappa |
| [infrastructure.md](docs/infrastructure.md) | profils Docker, mémoire |
| [lakehouse.md](docs/lakehouse.md) · [data_dictionary.md](docs/data_dictionary.md) | couches et colonnes |
| [application.md](docs/application.md) | API, écrans, moteur de décision, sécurité |
| [registre_traitement.md](docs/registre_traitement.md) | RGPD |
| [fiche_tp.md](docs/fiche_tp.md) · [scenario_demo.md](docs/scenario_demo.md) · [presentation_plan.md](docs/presentation_plan.md) | livrables pédagogiques |
| [limites.md](docs/limites.md) | limites du prototype |

## Arborescence
```
docker-compose.yml   .env.example   Makefile (Linux/WSL)   tasks.ps1 (Windows)   pyproject.toml
docker/              configs des services (postgres, connect, prometheus, grafana, airflow, mlflow, app, minio)
scripts/             vérification de l'infrastructure, politiques MinIO, installation WSL
src/fraudguard/
  common/            logique partagée batch/speed (règle d'or) : config, spark_session, schemas,
                     rules (nettoyage), silver (process), pii, features, business_rules
  ingestion/         générateur clients, producteur Kafka, Debezium, Bronze (batch, flux, CDC)
  silver/            transactions (batch + flux), CDC clients/comptes, Great Expectations
  gold/              features, cube, KPI, réconciliation MERGE, export vers PostgreSQL, maintenance
  ml/                entraînement, registre MLflow (@champion), scoring, explicabilité, rétroaction
  speed/             scoring temps réel (Spark Structured Streaming)
  governance/        effacement RGPD
  api/               backend FastAPI : core/ (sécurité) · db/ (schéma) · services/ · routers/
frontend/            interface web + PWA mobile (HTML/CSS/JS sans framework, service worker)
mobile/              coque Expo (React Native WebView) pour ouvrir l'application avec Expo Go
quality/gx/          suites Great Expectations
dags/                DAG Airflow (nightly, maintenance)
notebooks/           exploration et analyse (pas de logique métier)
tests/               pytest (SparkSession locale en fixture)
docs/                architecture, dictionnaire de données, application, fiche TP, registre RGPD, limites
data/raw/            PaySim (gitignoré)
```

## Avancement
| Étape | Contenu | État |
|---|---|---|
| 0 | Initialisation du dépôt, config, SparkSession Delta | ✅ |
| 1 | Infrastructure Docker Compose | ✅ (profil core validé) |
| 2 | Clients Faker + CDC Debezium | ✅ |
| 3 | Producteur Kafka | ✅ sur échantillon synthétique (à rejouer sur PaySim) |
| 4 | Bronze | ✅ PaySim complet : 6 362 620 lignes |
| 5 | Silver + Great Expectations | ✅ PaySim complet : 6 348 609 transactions, 1 222 rejets, 23 règles de qualité sur 23 |
| 6 | Features + cube Gold | ✅ 20 % des comptes (`GOLD_ACCOUNT_SHARE`) : 1 271 432 features, 8 925 cellules de cube |
| 7 | ML + MLflow | ✅ LR/GBT, avec/sans soldes, alias `champion` (GBT sans soldes, AUC-PR 0,285) : [ml_results.md](docs/ml_results.md) |
| 8 | Speed + réconciliation | ✅ règles métier + listes + explicabilité, `MERGE` batch/speed |
| 9 | Airflow | DAG `fraudguard_nightly` et `fraudguard_maintenance` écrits ; exécution dans Airflow à faire |
| 10 | Dashboards et supervision | ✅ tableau de bord et supervision de l'application ; Grafana (9 panneaux) et Superset configurés, à lancer |
| 11 | Gouvernance et RGPD | ✅ registre, effacement, politiques MinIO, audit, 2FA ; catalogue OpenMetadata à alimenter |
| 12 | Livrables + application | ✅ application web/mobile, docs ; Gold et modèle sur 20 % des comptes ([limites](docs/limites.md)) |
| 12 bis | Sécurité client | ✅ passkeys (WebAuthn), notifications push (VAPID), « Est-ce bien vous ? » ; testés sans navigateur, à vérifier sur téléphone en HTTPS |

## Configuration
Toute la configuration passe par des variables d'environnement (voir [.env.example](.env.example)),
lues par `src/fraudguard/common/config.py`. Aucun secret dans le code : le sel de pseudonymisation vient de `PII_SALT`.
