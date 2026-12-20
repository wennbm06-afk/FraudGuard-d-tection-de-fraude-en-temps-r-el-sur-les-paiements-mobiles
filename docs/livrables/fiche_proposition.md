# Fiche de proposition : FraudGuard

**Module** : Processus Décisionnel Big Data, EMSI, 5e année IA & Data

**Titre** : FraudGuard, détection de fraude en temps réel sur les paiements mobiles

**Problème métier** : un virement mobile frauduleux est retiré en espèces en quelques minutes. L'équipe risque doit
donc décider pendant le paiement, tout en gardant un historique fiable pour piloter le risque et entraîner un modèle.

| Source | Volumétrie | Mode d'accès |
|---|---|---|
| PaySim (Kaggle, CSV) | 6 362 620 transactions, 744 heures, 8 213 fraudes (0,13 %) | batch |
| Topic Kafka `transactions` | flux rejoué depuis PaySim et paiements de l'application | streaming |
| PostgreSQL `bank` (clients Faker) | 100 000 clients, 120 056 comptes, 5 000 marchands | CDC (Debezium) |

**Architecture : Lambda en médaillon.** Le batch nocturne recalcule l'historique, réentraîne le modèle et fait foi ; le
flux donne un score provisoire pendant le paiement. Les deux se rejoignent dans Gold par `MERGE` sur `transaction_id`.
Kappa est écartée : les étiquettes de fraude arrivent après enquête et le modèle s'apprend sur tout l'historique, donc un
batch reste nécessaire.

**Question prédictive** : cette transaction est-elle frauduleuse, d'après ce que l'on sait quand elle est émise ?

**Indicateurs** : AUC-PR, rappel, précision, part de transactions normales signalées, montant protégé, latence de
décision (objectif : moins de 5 s).

**Données personnelles** : identité et contact des clients (simulés), comptes, transactions. Identifiants pseudonymisés
par SHA-256 salé dès Silver, aucune donnée nominative dans Gold, registre de traitement (RGPD art. 30 et loi 09-08),
droit à l'effacement, revue humaine des décisions (art. 22).

| Rôle | Responsabilités |
|---|---|
| Wenn BOUKA | ingestion, lakehouse, qualité (Kafka, Debezium, Bronze, Silver, Great Expectations) |
| Yahya BAID | cube Spark SQL, features, modèle, règles métier, scoring temps réel, application mobile |
| Ahmed RAOUI | Airflow, MLflow, tableaux de bord, supervision, catalogue, RGPD |

**Stack** : Kafka (KRaft), Debezium, Spark 3.5, Delta Lake 3.2, MinIO, Great Expectations, MLflow, Airflow, PostgreSQL,
FastAPI, Superset, Prometheus, Grafana, OpenMetadata, Docker Compose.
