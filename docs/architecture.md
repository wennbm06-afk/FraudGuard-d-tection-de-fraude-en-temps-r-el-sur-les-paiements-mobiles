# Architecture FraudGuard

Architecture **Lambda** organisée en **médaillon** (Bronze / Silver / Gold) sur un lakehouse Delta Lake
(MinIO, bucket `lakehouse`). Toute la logique de nettoyage, de validation et de features est écrite une
seule fois dans `src/fraudguard/common/` et appelée par les deux couches.

```mermaid
flowchart LR
  subgraph Sources
    CSV[PaySim CSV<br/>historique]
    PROD[Producteur Kafka<br/>ingestion/producer.py]
    APP[Application mobile<br/>POST /api/transactions]
    PG[(PostgreSQL bank<br/>clients, comptes)]
  end
  subgraph Kafka[Kafka KRaft]
    T[[transactions]]
    CDC[[bank.public.*]]
    A[[fraud_alerts]]
    L[[fraud_scores_live]]
  end
  PROD --> T
  APP --> T
  PG -- Debezium CDC --> CDC

  subgraph Lake[Lakehouse Delta sur MinIO]
    B[(Bronze<br/>brut + _ingestion_ts + _source)]
    S[(Silver<br/>nettoyé, dédupliqué,<br/>pseudonymisé, GX)]
    G[(Gold<br/>features, cube,<br/>fraud_scores, kpi)]
  end
  CSV -- bronze_batch --> B
  T -- bronze_stream --> B
  CDC -- bronze_cdc --> B

  subgraph Batch[Couche batch - Airflow, nuit]
    SB[silver.transactions / cdc] --> GX[Great Expectations] --> GF[gold.features + cube] --> TR[ml.train<br/>MLflow registry] --> RC[reconcile<br/>score_source=batch] --> KPI[kpi + serving]
  end
  B --> SB
  SB --> S
  S --> GF
  GF --> G
  RC --> G

  subgraph Speed[Couche speed - Structured Streaming]
    SS[score_stream<br/>règles + features common/<br/>modèle @champion]
  end
  T --> SS
  S -. historique 1 h .-> SS
  SS -- MERGE score_source=speed --> G
  SS --> A
  SS --> L
  L --> API
  TR -. alias champion .-> SS

  subgraph Service
    AN[(PostgreSQL analytics)]
    API[FastAPI + PWA<br/>web et mobile]
    SUP[Superset]
    GRA[Grafana / Prometheus]
  end
  G -- gold.serving --> AN
  AN --> API
  AN --> SUP
  SS -- métriques --> GRA
  PROD -- métriques --> GRA
```

## Couches
| Couche | Rôle | Code |
|---|---|---|
| Bronze | Copie brute, append ou overwrite idempotent, colonnes de lignage | `ingestion/bronze_*.py` |
| Silver | `common/rules.py` (rejets, déduplication), `common/pii.py` (SHA-256 salé), CDC appliqué par MERGE ordonné, validation GX bloquante | `silver/` |
| Gold | `common/features.py` (fenêtre 1 h par compte, nouveau bénéficiaire, référentiel), cube `GROUP BY CUBE`, scores, KPI | `gold/` |
| Batch | DAG `fraudguard_nightly` : recalcule tout l'historique, réentraîne, promeut le candidat si son AUC-PR dépasse celle du champion **sur le même jeu de test**, rescore les périodes closes | `dags/` |
| Speed | Kafka → `foreachBatch` : mêmes fonctions `common/`, modèle `models:/fraudguard-model@champion` rechargé à chaud, alertes Kafka | `speed/score_stream.py` |
| Réconciliation | `MERGE` sur `transaction_id` : un score `batch` remplace toujours, un score `speed` n'écrase jamais un `batch` ; le batch supprime ses scores orphelins (transaction absente du recalcul) | `ml/scoring.py`, `gold/reconcile.py` |
| Service | Copie PostgreSQL légère de Gold (pas de JVM dans l'API), API REST, flux SSE des alertes, PWA installable | `gold/serving.py`, `api/` |

## Pourquoi Lambda plutôt que Kappa ?
| Critère | Lambda (choisi) | Kappa |
|---|---|---|
| Recalcul sur tout l'historique (nouvelles features, nouveau modèle) | naturel (batch nocturne) | rejouer tout le topic : rétention Kafka longue et coûteuse |
| Réentraînement ML | batch, sur données Silver validées | nécessite quand même un job batch |
| Corrections tardives (labels de fraude confirmés, CDC) | le batch fait foi et remplace les scores provisoires | complexe (état à reconstruire) |
| Duplication de code | **évitée** par `common/` (fonctions pures partagées) | pas de duplication par construction |
| Complexité opérationnelle | deux chemins à superviser | un seul |

Le principal reproche fait à Lambda (deux bases de code) est neutralisé ici par la règle « aucune logique
dupliquée » : le streaming appelle `common.silver.process()` et `common.features`, testés pour donner
le même résultat que le batch (`tests/test_features.py`).

## Garanties
- **Exactly-once** Kafka → Bronze : checkpoints Structured Streaming + puits Delta transactionnel.
- **Idempotence** : batch en overwrite, streaming en MERGE insert-only sur `transaction_id`.
- **Qualité** : attentes critiques GX bloquantes (code retour 1 → tâche Airflow en échec) ; quarantaine avec motif.
- **Confidentialité** : aucune PII en Silver/Gold (contrôle GX), politique MinIO à moindre privilège.

## Contraintes matérielles
Profils Docker Compose (`core`, `ui`, `ml`, `orchestration`, `viz`, `gov`), `mem_limit` sur chaque service,
Spark `local[*]` avec `spark.driver.memory` ≤ 4 Go et 8 partitions de shuffle. Une seule instance PostgreSQL
(bases `bank`, `airflow`, `mlflow`, `superset`, `analytics`).
