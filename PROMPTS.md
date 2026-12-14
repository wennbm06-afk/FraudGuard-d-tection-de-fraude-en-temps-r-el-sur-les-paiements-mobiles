# FraudGuard : prompts Claude Code, étape par étape

## Mode d'emploi
1. Crée le dossier `fraudguard/`, ouvre-le dans VS Code et place `CLAUDE.md` à la racine.
2. Télécharge PaySim sur Kaggle (« Synthetic Financial Datasets For Fraud Detection ») et dépose le CSV dans `data/raw/`.
3. Sous Windows, travaille dans WSL2 et donne au moins 10 Go de RAM à Docker.
4. Lance Claude Code dans le terminal de VS Code (`claude`). Pour chaque étape :
   - passe en **mode plan** (Shift+Tab) et colle le prompt ;
   - relis le plan, corrige-le si besoin, puis valide ;
   - vérifie les critères de validation toi-même, puis committe (`git commit`) ;
   - lance `/clear` avant l'étape suivante pour garder un contexte propre (`CLAUDE.md` est relu automatiquement).
5. Colle **une seule étape à la fois**.

---

## Étape 0 : initialisation du dépôt
```
Lis CLAUDE.md. Initialise le dépôt FraudGuard :
- git init, .gitignore (data/raw, .env, __pycache__, .venv, spark-warehouse, mlruns, checkpoints)
- pyproject.toml (Python 3.11) avec pyspark 3.5.x, delta-spark compatible, kafka-python ou confluent-kafka,
  faker, psycopg[binary], great_expectations (version épinglée), mlflow, pytest, ruff
- l'arborescence complète décrite dans CLAUDE.md, avec des __init__.py
- src/fraudguard/common/config.py : lecture des variables d'environnement (endpoints MinIO, Kafka, Postgres, PII_SALT, chemins des tables)
- src/fraudguard/common/spark_session.py : une fonction get_spark(app_name) qui configure Delta Lake, S3A vers MinIO,
  le package Kafka, driver 4g et 8 partitions de shuffle
- .env.example documenté, Makefile (setup, up-core, up-ml, up-orch, up-viz, up-gov, down, test, lint)
- un README.md squelette
Validation attendue : `make setup` crée le venv, `make test` passe (un test qui démarre une SparkSession locale et écrit puis relit une table Delta dans un dossier temporaire).
```

## Étape 1 : infrastructure Docker Compose
```
Écris docker-compose.yml avec des profils et des mem_limit, en respectant la contrainte de 16 Go de RAM :
- core : Kafka (KRaft, 1 broker), Kafka Connect avec Debezium PostgreSQL, PostgreSQL 16 (wal_level=logical,
  script d'init qui crée les bases bank, airflow, mlflow, superset), MinIO + un job mc qui crée le bucket lakehouse,
  Kafka UI (léger, optionnel)
- ml : serveur MLflow (backend Postgres, artefacts s3://lakehouse/mlflow sur MinIO)
- orchestration : Airflow en LocalExecutor, avec une image personnalisée (docker/airflow/Dockerfile) contenant Java 17,
  pyspark et le package fraudguard monté en volume, pour exécuter les jobs Spark en mode local
- viz : Superset, Prometheus, Grafana (provisioning de la datasource Prometheus)
- gov : OpenMetadata avec ses dépendances (à lancer seul)
Ajoute des healthchecks et un script scripts/check_infra.sh qui vérifie chaque service du profil lancé.
Validation attendue : `make up-core` puis `scripts/check_infra.sh` affiche tous les services du profil core au vert ; donne-moi la consommation mémoire mesurée avec `docker stats`.
```

## Étape 2 : génération des données clients et CDC Debezium
```
Partie Wenn, source 3 :
1. src/fraudguard/ingestion/generate_customers.py : avec Faker (locale fr_FR, seed fixe), crée dans la base bank
   les tables customers (id, nom, téléphone, e-mail, numéro CIN, région, segment, date d'ouverture),
   accounts (id, customer_id, plafond, statut) et merchants, ainsi qu'une table de correspondance
   paysim_name -> account_id, déterministe, pour relier les nameOrig de PaySim aux comptes (environ 100 000 clients).
   Ajoute une option --updates qui simule des mises à jour continues (plafonds, statuts, déménagements).
2. src/fraudguard/ingestion/register_debezium.py + docker/connect/bank-connector.json : enregistre le connecteur
   Debezium PostgreSQL (pgoutput, topic.prefix=bank, tables customers, accounts et merchants).
3. Documente les colonnes dans docs/data_dictionary.md, en marquant les colonnes PII.
Validation attendue : les topics bank.public.customers et bank.public.accounts existent ; une mise à jour faite avec --updates apparaît comme événement op='u' dans Kafka (montre-moi la commande pour le vérifier).
```

## Étape 3 : producteur Kafka du flux de transactions
```
Partie Wenn, source 2 : src/fraudguard/ingestion/producer.py
- Rejoue des transactions PaySim (par défaut les steps postérieurs à une date de coupure, pour ne pas mélanger avec l'historique batch),
  enrichies avec transaction_id (UUID), event_ts (horodatage réel), account_id (via la table de correspondance), canal et localisation.
- Débit réglable de 100 à 1 000 événements/s (--rate), clé du message = account_id, sérialisation JSON, acks=all.
- Topic transactions avec 3 partitions (création idempotente).
- Option --inject-anomalies : quelques doublons et champs invalides, pour tester la qualité.
- Expose des métriques Prometheus (messages envoyés, erreurs) sur un port local.
Écris le schéma JSON du message dans src/fraudguard/common/schemas.py (StructType Spark) et dans docs/.
Validation attendue : à --rate 500, le débit mesuré est proche de 500 msg/s sur 60 s ; les messages sont lisibles dans Kafka UI.
```

## Étape 4 : couche Bronze (batch + streaming + CDC)
```
Partie Wenn : couche Bronze dans s3a://lakehouse/bronze/ (format Delta)
- bronze_batch.py : PaySim CSV -> bronze.paysim_raw (schéma explicite, colonnes _ingestion_ts, _source, _file_name), partitionnement par step/24 (jour).
- bronze_stream.py : Structured Streaming depuis Kafka transactions -> bronze.transactions_raw (valeur brute + clé, topic,
  partition, offset, timestamp Kafka, _ingestion_ts), checkpoint dans MinIO, trigger de 2 secondes.
- bronze_cdc.py : topics Debezium -> bronze.cdc_customers et bronze.cdc_accounts (enveloppe Debezium conservée telle quelle).
Aucune règle métier en Bronze. Ajoute des tests sur un petit échantillon.
Validation attendue : nombre de lignes de bronze.paysim_raw = 6 362 620 ; le streaming tourne et le nombre de lignes de bronze.transactions_raw augmente ; explique-moi les garanties obtenues (checkpoint + offsets : at-least-once côté source, écriture Delta idempotente par micro-batch).
```

## Étape 5 : couche Silver, module de règles partagé et Great Expectations
```
Partie Wenn : la couche la plus importante pour la règle « pas de logique dupliquée ».
1. src/fraudguard/common/rules.py : fonctions pures DataFrame -> DataFrame (typage, normalisation de `type`, montants >= 0,
   déduplication sur transaction_id, rejet des lignes invalides vers une table silver.quarantine avec le motif du rejet).
2. src/fraudguard/common/pii.py : hachage SHA-256 salé (sel = PII_SALT) des identifiants client et compte ;
   la table de correspondance va dans un chemin séparé, silver_restricted/, réservé à l'équipe risque.
3. silver.transactions (batch et streaming appellent exactement les mêmes fonctions), silver.customers et silver.accounts :
   application du CDC Debezium avec MERGE (gestion de op c/u/d, dernière version par clé), sans nom, e-mail ni CIN.
4. quality/ : suites Great Expectations pour silver.transactions et silver.customers (non-null, unicité de transaction_id,
   valeurs autorisées de type, bornes des montants, cohérence des soldes), lancées par un script qui échoue si une attente critique est violée.
   Génère les Data Docs.
5. Tests pytest qui prouvent que le DataFrame batch et le DataFrame streaming passent par les mêmes fonctions.
Validation attendue : rapport GX vert sur les données propres ; les anomalies injectées par le producteur se retrouvent en quarantaine ; aucune colonne PII en clair dans silver/.
```

## Étape 6 : features et cube Spark SQL (Gold)
```
Partie Membre 2 :
1. src/fraudguard/common/features.py (partagé batch/speed) : ratio montant/solde, écart de solde avant/après,
   nombre et montant des transactions du compte sur la dernière heure, type, heure de la journée, ancienneté du client,
   nouveau bénéficiaire ou non. Pour la fenêtre d'une heure, prévois deux implémentations qui renvoient le même résultat :
   une fenêtre glissante en batch, et une version pour le streaming qui, dans foreachBatch, lit l'historique récent de silver.transactions.
   Ajoute un test qui vérifie l'égalité des deux versions sur un même échantillon.
2. gold.features : table des features avec le label isFraud.
3. gold.fraud_cube : cube Spark SQL (CUBE ou GROUPING SETS) par type de transaction, heure, segment client et région :
   nombre de transactions, nombre de fraudes, montant total et montant frauduleux.
4. gold.kpi_daily : taux de fraude détectée, montant bloqué, faux positifs, latence p50/p95 (rempli après l'étape 8).
Montre un EXPLAIN de la requête du cube et commente-le.
Validation attendue : le cube répond à la question « comment évoluent le volume et le montant de fraude selon le type, l'heure, le segment et la région ? » ; montre 3 requêtes d'exemple.
```

## Étape 7 : entraînement ML et MLflow
```
Partie Membre 2 + Membre 3 : src/fraudguard/ml/train.py
- Découpage temporel (train sur les premiers steps, test sur les derniers), pas de découpage aléatoire.
- Pipeline Spark MLlib : StringIndexer/OneHotEncoder + VectorAssembler + modèle.
- Comparaison GBTClassifier, RandomForestClassifier et LogisticRegression (référence).
- Déséquilibre : colonne de poids de classe + sous-échantillonnage des non-fraudes ; compare les deux approches.
- Métriques : AUC-PR, rappel à précision fixée (par exemple 90 %), matrice de confusion, seuil de décision choisi et justifié.
  Pas d'accuracy seule.
- Deux expériences : avec et sans les features de solde PaySim, pour mesurer la fuite de données ; commente l'écart.
- Tout est tracé dans MLflow (paramètres, métriques, courbe PR en artefact, modèle Spark) ; le meilleur modèle est enregistré
  dans le registry `fraudguard-model` avec l'alias `champion`.
Validation attendue : un tableau comparatif des modèles dans docs/ml_results.md et le modèle champion visible dans l'interface MLflow.
```

## Étape 8 : couche speed (scoring temps réel) et réconciliation
```
Partie Membre 2 : src/fraudguard/speed/score_stream.py
- Lit le topic Kafka transactions, applique common/rules.py puis common/features.py (aucune règle réécrite).
- Charge le modèle MLflow `models:/fraudguard-model@champion` et le recharge périodiquement si l'alias change.
- Dans foreachBatch : scoring, puis MERGE dans gold.fraud_scores (transaction_id, score, prediction, score_source='speed',
  model_version, event_ts, scored_ts) ; au-dessus du seuil, publication d'une alerte sur le topic Kafka fraud_alerts.
- Mesure la latence de bout en bout (scored_ts - event_ts) et l'expose à Prometheus.
- src/fraudguard/gold/reconcile.py : le batch recalcule les scores des périodes clôturées et fait un MERGE avec
  score_source='batch', qui remplace les scores speed ; le cas inverse ne doit jamais se produire (un score speed n'écrase jamais un score batch).
Validation attendue : avec le producteur à 500 msg/s, la latence p95 est inférieure à 5 s ; après reconcile, plus aucun score speed sur une période clôturée ; test du MERGE sur un petit jeu de données.
```

## Étape 9 : orchestration Airflow (couche batch nocturne)
```
Partie Membre 3 : dags/fraudguard_nightly.py
Ordre : bronze_batch (CDC compacté) -> silver -> validation GX (stoppe le DAG en cas d'échec) -> features -> cube
-> train (enregistre un nouveau candidat) -> promotion de l'alias champion seulement si l'AUC-PR dépasse celle du champion actuel
-> reconcile -> kpi_daily.
Planification quotidienne, retries, SLA, idempotence (relancer le DAG deux fois ne crée pas de doublons).
Ajoute un DAG de maintenance : OPTIMIZE + VACUUM sur les tables Delta et application de la conservation par couche.
Validation attendue : une exécution complète réussie dans l'interface Airflow (capture d'écran à mettre dans docs/).
```

## Étape 10 : dashboards et supervision
```
Partie Membre 3 :
- Superset : connexion aux tables Gold (via le Thrift Server Spark ou un export Parquet/Postgres de gold.kpi_daily et gold.fraud_cube ; choisis l'option la plus légère et justifie-la).
  Dashboard « Pilotage fraude » : fraude détectée et montant bloqué par jour, faux positifs par jour, taux de fraude par type et segment,
  carte ou tableau par région.
- Prometheus + Grafana : dashboard « Santé de la plateforme » : débit du producteur, lag du consumer, latence de scoring p50/p95,
  durée des micro-batchs, alertes émises. Provisionne le dashboard en JSON dans docker/grafana/.
- Rôles Superset : analyste risque en lecture seule sur Gold.
Validation attendue : captures des deux dashboards dans docs/.
```

## Étape 11 : gouvernance et RGPD
```
Partie Membre 3 :
- OpenMetadata (profil gov, lancé seul) : ingestion des métadonnées des tables Delta, étiquette PII sur les colonnes sensibles,
  lignage Bronze -> Silver -> Gold.
- Contrôle d'accès : utilisateurs et policies MinIO (ingénieur data : tout ; data scientist : silver et gold ; analyste : gold seulement ; silver_restricted : équipe risque).
- src/fraudguard/gold/erase_customer.py : droit à l'effacement, avec DELETE sur toutes les couches à partir d'un identifiant client
  (en passant par la table de correspondance), puis VACUUM ; un test prouve que le client n'est plus retrouvable, même par time travel après VACUUM.
- docs/registre_traitement.md : finalité, base légale (intérêt légitime, lutte contre la fraude), catégories de données,
  durées de conservation par couche, destinataires, mesures de sécurité, références RGPD et loi 09-08 (CNDP).
Validation attendue : démonstration de l'effacement de bout en bout et capture du lignage dans OpenMetadata.
```

## Étape 12 : livrables, tests et vérification finale
```
Prépare les livrables :
- README.md complet : prérequis, démarrage profil par profil, scénario de démonstration en 10 minutes, dépannage.
- docs/architecture.md avec un schéma Mermaid de l'architecture Lambda en médaillon et la justification du choix contre Kappa.
- docs/data_dictionary.md (origine, génération et colonnes de chaque jeu de données).
- docs/fiche_tp.md : objectif, étapes, manipulations essentielles, résultats attendus et vérifications.
- docs/limites.md : scores speed provisoires, fuite de données de PaySim, données simulées, mono-nœud, exactly-once réellement obtenu ou non.
- Un plan de présentation PowerPoint (problématique, concepts, architecture, choix techniques, résultats, limites) dans docs/presentation_plan.md.
Ensuite, vérifie tout depuis un clone propre : make setup, make test, make lint, démarrage de chaque profil.
Liste ce qui ne marche pas et corrige-le.
```

---

## Prompts utiles en cours de route
- **Débogage** : `Voici l'erreur : <colle-la>. Trouve la cause avant de modifier quoi que ce soit, explique-la, puis propose la correction minimale.`
- **Mémoire saturée** : `docker stats montre <résultat>. Réduis l'empreinte mémoire sans changer l'architecture, et liste les compromis.`
- **Revue** : `Relis le code de l'étape <N> par rapport à CLAUDE.md : logique dupliquée, PII en Gold, secrets en dur, non-idempotence. Donne une liste, ne corrige rien encore.`
- **Explication pour la soutenance** : `Explique-moi <concept> tel qu'il est implémenté dans notre code, avec les fichiers et lignes concernés, comme si je devais le défendre devant un jury.`
