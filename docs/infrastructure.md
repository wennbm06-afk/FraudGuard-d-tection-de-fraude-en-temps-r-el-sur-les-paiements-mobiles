# Infrastructure Docker Compose

Fichier : [`docker-compose.yml`](../docker-compose.yml). Toute la configuration vient de `.env` (voir `.env.example`).

## Profils
Chaque service appartient à un profil ; on ne lance jamais tous les profils ensemble.

| Profil | Lancement (Windows / Linux) | Contenu |
|---|---|---|
| `core` | `.\tasks.ps1 up-core` / `make up-core` | `kafka`, `connect`, `postgres`, `minio`, `minio-init` |
| `ui` | `.\tasks.ps1 up-ui` / `make up-ui` | `kafka-ui` (core + ui) |
| `ml` | `.\tasks.ps1 up-ml` / `make up-ml` | `mlflow` (core + ml) |
| `orchestration` | `.\tasks.ps1 up-orch` / `make up-orch` | `airflow-init`, `airflow` (core + orchestration) |
| `viz` | `.\tasks.ps1 up-viz` / `make up-viz` | `superset`, `prometheus`, `grafana` (core + viz) |
| `gov` | `.\tasks.ps1 up-gov` / `make up-gov` | `om-postgres`, `om-elasticsearch`, `om-migrate`, `openmetadata` (seul) |

Vérification : `.\tasks.ps1 check` (ou `bash scripts/check_infra.sh`). Le script contrôle la santé Docker
de chaque conteneur lancé, fait des tests fonctionnels (API Kafka, plugin Debezium, `wal_level`, bases
PostgreSQL, bucket `lakehouse`, endpoints HTTP) et affiche `docker stats`. Code retour non nul en cas d'échec.

## Choix techniques
- **Kafka en KRaft** (image officielle `apache/kafka`), un broker qui est aussi contrôleur, sans ZooKeeper.
  Deux listeners : `kafka:29092` pour les conteneurs, `localhost:9092` pour l'hôte (producteur, Spark).
  3 partitions par défaut, rétention de 72 h.
- **Kafka Connect** : image Debezium 2.7 (connecteur PostgreSQL inclus), convertisseurs JSON.
- **PostgreSQL 16** unique : `wal_level=logical` (prérequis Debezium/pgoutput). Le script
  `docker/postgres/init/01-create-databases.sh` crée les bases `bank` (source CDC), `airflow`, `mlflow`
  et `superset` au premier démarrage du volume.
- **MinIO** : le job `minio-init` crée le bucket `lakehouse` (idempotent), puis s'arrête.
- **MLflow** : image construite (`docker/mlflow/Dockerfile`), car l'image officielle n'a ni `psycopg2` ni `boto3`.
- **Airflow** : image construite (`docker/airflow/Dockerfile`) avec Java 17 et PySpark ; le code `src/` est
  monté en lecture seule et ajouté au `PYTHONPATH`. Scheduler et webserver tournent dans **un seul
  conteneur** (LocalExecutor), pour économiser environ 600 Mo.
- **OpenMetadata** : sans le conteneur d'ingestion (un Airflow complet de plus) ; les métadonnées seront
  ingérées depuis l'hôte avec le CLI `metadata` (étape 11). Il a sa propre base, car il se lance seul.

### Image MinIO
L'image officielle `minio/minio` a été retirée de Docker Hub en octobre 2025 et le projet amont est en
maintenance. L'image est donc paramétrable (`MINIO_IMAGE`, `MC_IMAGE` dans `.env`). Choix retenu :
`pgsty/minio` / `pgsty/mc`, fork communautaire maintenu, avec des tags épinglés. Alternatives :
`bitnamilegacy/minio` (figée en 2025) et `cgr.dev/chainguard/minio` (tag `latest` seulement en gratuit).

## Budget mémoire
CLAUDE.md suppose 16 Go de RAM. La machine de développement actuelle n'a que **7,8 Go**, dont environ 4 Go pour
Docker (valeur par défaut de WSL2). D'où :
- des `mem_limit` sur chaque service et des heaps JVM bornés (`KAFKA_HEAP_OPTS`, `HEAP_OPTS`, `JAVA_OPTS`) ;
- des healthchecks Kafka par test TCP (un outil CLI Kafka lancerait une seconde JVM dans le conteneur) ;
- `SPARK_DRIVER_MEMORY=2g` dans `.env` sur l'hôte, et 1g pour Spark dans le conteneur Airflow ;
- au plus `core` + un autre profil à la fois, et `gov` seul.

| Profil | Somme des `mem_limit` |
|---|---|
| core | 2,4 Go (kafka 768m, connect 768m, postgres 384m, minio 384m, minio-init 64m) |
| ui | 384m |
| ml | 512m |
| orchestration | 1,8 Go (airflow) ; `airflow-init` 768m, ponctuel |
| viz | 1,5 Go (superset 1g, prometheus 256m, grafana 256m) |
| gov | 2,8 Go (openmetadata 1,5g, elasticsearch 1g, postgres 256m) ; `om-migrate` 1g, ponctuel |

Mesure réelle du profil `core` + `ui` (`docker stats`, au repos, 16/12/2026) :

| Conteneur | Mémoire utilisée / limite |
|---|---|
| connect | 439 Mo / 768 Mo |
| kafka | 378 Mo / 768 Mo |
| kafka-ui | 270 Mo / 384 Mo |
| minio | 85 Mo / 384 Mo |
| postgres | 19 Mo / 384 Mo |
| **Total** | **≈ 1,2 Go** (≈ 0,9 Go sans Kafka UI) |

Sur une machine de 16 Go, on peut donner 8 à 10 Go à Docker (`%USERPROFILE%\.wslconfig` : `[wsl2]` puis
`memory=10GB`) et remonter `SPARK_DRIVER_MEMORY` à 4g.

## Ports
Côté hôte, utiliser `127.0.0.1` plutôt que `localhost` : sous Windows, `localhost` se résout d'abord en IPv6
(`::1`) et Docker Desktop laisse alors certaines requêtes sans réponse. Le listener Kafka externe annonce
donc `127.0.0.1:9092`, et `.env.example` utilise `127.0.0.1` pour Kafka, MinIO, PostgreSQL et MLflow.

| Service | URL hôte |
|---|---|
| Kafka (bootstrap) | `localhost:9092` |
| Kafka Connect REST | http://localhost:8083 |
| PostgreSQL | `localhost:5432` |
| MinIO API / console | http://localhost:9000 / http://localhost:9001 |
| Kafka UI | http://localhost:8085 |
| MLflow | http://localhost:5000 |
| Airflow | http://localhost:8080 |
| Superset | http://localhost:8088 |
| Prometheus / Grafana | http://localhost:9090 / http://localhost:3000 |
| OpenMetadata | http://localhost:8585 |
