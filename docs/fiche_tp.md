# Fiche de TP : détection de fraude en temps réel (architecture Lambda en médaillon)

**Module** : Processus Décisionnel Big Data (EMSI, 5e année IA & Data) · **Durée** : 2 × 3 h ·
**Prérequis** : Docker Desktop (8 Go alloués minimum), Python 3.11, Java 17, PaySim dans `data/raw/`.

## Objectifs
1. Mettre en place une ingestion multi-sources (fichier, flux Kafka, CDC Debezium) dans un lakehouse Delta.
2. Structurer les données en couches Bronze / Silver / Gold avec contrôle qualité (Great Expectations) et pseudonymisation.
3. Construire un cube OLAP et des features communes au batch et au streaming.
4. Entraîner, suivre et déployer un modèle (MLflow, alias `champion`), puis scorer en temps réel (< 5 s).
5. Réconcilier batch et speed (`MERGE` Delta), orchestrer (Airflow) et superviser (Prometheus/Grafana).
6. Exposer les résultats dans une application métier (équipe risque + client mobile) et respecter le RGPD.

## Étapes et manipulations essentielles
| # | Manipulation | Commande | Vérification attendue |
|---|---|---|---|
| 1 | Démarrer le socle | `.\tasks.ps1 up-core` | `docker compose ps` : kafka, postgres, minio, connect *healthy* |
| 2 | Clients + CDC | `python -m fraudguard.ingestion.generate_customers` puis `register_debezium` | `UPDATE accounts ...` → événement `op='u'` dans `bank.public.accounts` |
| 3 | Flux de transactions | `python -m fraudguard.ingestion.producer --rate 200` | métriques `http://127.0.0.1:8000/metrics`, topic `transactions` qui grossit |
| 4 | Bronze | `python -m fraudguard.ingestion.bronze_batch` / `bronze_stream` / `bronze_cdc` | comptage Bronze = lignes du CSV ; colonnes `_ingestion_ts`, `_source` |
| 5 | Silver + qualité | `python -m fraudguard.silver.transactions --mode batch` puis `silver.quality` | Data Docs : toutes les attentes au vert ; aucun `nameOrig` en clair |
| 6 | Features + cube | `python -m fraudguard.gold.features` puis `gold.cube` | test `test_features.py` : features batch = streaming |
| 7 | Modèle | `python -m fraudguard.ml.mlflow_server` puis `ml.train --models lr,gbt` | MLflow : runs avec/sans soldes, alias `champion` |
| 8 | Speed + réconciliation | `python -m fraudguard.speed.score_stream` ; `gold.reconcile --lag-days 1` | latence p95 < 5 s ; `score_source` passe de `speed` à `batch` |
| 9 | Orchestration | profil `orchestration`, DAG `fraudguard_nightly` | toutes les tâches vertes |
| 10 | Application | `python -m fraudguard.gold.serving` puis `python -m fraudguard.api` | scénario de [scenario_demo.md](scenario_demo.md) |
| 11 | RGPD | `python -m fraudguard.governance.erase_customer CUS-0000042 --dry-run` | rapport des lignes concernées par couche |

## Résultats attendus
- Bronze ≈ 6 362 620 lignes PaySim ; Silver dédupliquée, pseudonymisée, validée ; cube Gold interrogeable en SQL.
- Modèle **sans** soldes promu `@champion` ; écart de performance avec/sans soldes expliqué (fuite de données).
- Paiement saisi dans l'application → verdict en quelques secondes, dossier ouvert pour toute opération suspecte.
- Après le batch nocturne, les scores provisoires des jours clôturés sont remplacés (`score_source = batch`).

## Questions de réflexion
1. Pourquoi le batch « fait-il foi » ? Que se passe-t-il pour une transaction arrivée en retard ?
2. Où se trouve la logique de nettoyage ? Que risque-t-on à la dupliquer dans le streaming ?
3. Pourquoi évaluer le modèle sans les colonnes de solde ? Quel métrique choisir avec 0,13 % de fraudes ?
4. Quelles données sont personnelles ? Comment l'effacement est-il garanti dans des tables Delta versionnées ?
5. Lambda ou Kappa : quels arguments pour ce cas d'usage ([architecture.md](architecture.md)) ?

## Pour aller plus loin
Application mobile native avec notifications push, SHAP pour l'explicabilité, détection de dérive des données,
déploiement multi-nœuds (Kubernetes, Spark sur YARN/K8s).
