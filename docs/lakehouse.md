# Lakehouse médaillon (MinIO `s3a://lakehouse`, format Delta Lake)

Chemins : `<LAKEHOUSE_ROOT>/<couche>/<table>` (`Settings.table_path`) ; checkpoints de streaming dans
`<LAKEHOUSE_ROOT>/_checkpoints/<job>` (`Settings.checkpoint_path`).

## Bronze : données brutes
Règle : **aucune transformation métier**. On ajoute seulement des colonnes techniques ; aucune ligne n'est
filtrée, même illisible (la quarantaine est une règle Silver).

| Table | Job | Source (`_source`) | Contenu | Partition |
|---|---|---|---|---|
| `bronze/paysim_raw` | `ingestion.bronze_batch` (batch, overwrite) | `paysim_csv` | 11 colonnes PaySim d'origine (schéma explicite `PAYSIM_CSV_SCHEMA`) + `_ingestion_ts`, `_source`, `_file_name` | `day` = (step - 1) div 24, soit 0 à 30 |
| `bronze/transactions_raw` | `ingestion.bronze_stream` (streaming, trigger 2 s) | `kafka_transactions` | `key`, `value` (JSON brut), `topic`, `partition`, `offset`, `kafka_ts` + `_ingestion_ts`, `_source` | `_ingestion_date` |
| `bronze/cdc_customers`, `cdc_accounts`, `cdc_merchants` | `ingestion.bronze_cdc` (streaming, trigger 10 s, ou `--available-now`) | `cdc_postgres` | enveloppe Debezium intacte dans `value` (before, after, op, source, ts_ms) | `_ingestion_date` |

Le code commun Kafka vers Delta est dans `ingestion/kafka_bronze.py` (une seule implémentation pour les
transactions et le CDC).

### Garanties de livraison (Kafka vers Bronze)
1. **Source rejouable** : Spark lit Kafka par plages d'offsets. Avant chaque micro-batch, il écrit dans le
   checkpoint (`offsets/<batchId>`) la plage qu'il va traiter. Après une panne, il relit la dernière plage
   non validée : c'est de l'**at-least-once côté source**.
2. **Puits idempotent** : le puits Delta inscrit le couple (`queryId`, `batchId`) dans chaque commit du
   journal `_delta_log`. Si un micro-batch déjà commité est rejoué, Delta le reconnaît et ne réécrit rien.
3. **Résultat** : exactly-once **entre Kafka et la table Bronze**. Les doublons *présents dans le topic*
   (renvoi applicatif, `--inject-anomalies`, producteur relancé) restent des messages distincts, avec des
   offsets différents. Ils sont retirés en Silver par déduplication sur `transaction_id`.
4. `failOnDataLoss=false` : si la rétention Kafka (72 h) a supprimé des offsets non lus, le flux continue
   en le signalant au lieu de s'arrêter. Pour un prototype, on préfère la disponibilité ; le batch nocturne
   recalcule tout depuis PaySim de toute façon.

### Modes d'exécution
- Continu : `python -m fraudguard.ingestion.bronze_stream` (Ctrl+C pour arrêter).
- Exécution bornée : `--timeout 120`.
- Rattrapage batch (Airflow, « CDC compacté ») : `--available-now`. Spark traite tous les offsets disponibles
  puis s'arrête, avec les mêmes checkpoints que le mode continu, donc sans relecture ni perte.
- `maxOffsetsPerTrigger=50000` borne la taille d'un micro-batch (mémoire du driver : 2 Go sur la machine
  de 8 Go).

### Résultats de validation (16/12/2026, échantillon synthétique, en attendant le CSV PaySim)
| Contrôle | Résultat |
|---|---|
| `bronze_batch` sur `paysim_sample.csv` | 300 000 lignes lues, 300 000 écrites ; relance : toujours 300 000 (overwrite idempotent) |
| `bronze_stream` avec producteur à 200 msg/s | table : 0, 49 999 (rattrapage plafonné à 50 000), 81 886, 86 865, 89 256, puis 91 104 lignes |
| Kafka vs Bronze | 91 104 messages dans le topic `transactions`, 91 104 lignes dans `transactions_raw` (ni perte ni doublon) |
| `bronze_cdc --available-now` | `cdc_customers` 100 004 (100 000 snapshot + 4 updates), `cdc_accounts` 120 062 (120 056 + 6), `cdc_merchants` 5 000 |
| Relance de `bronze_cdc` | comptes identiques (les checkpoints évitent toute relecture) |
| PaySim réel (19/12/2026) | `bronze.paysim_raw` : 6 362 620 lignes, identique au CSV (6 362 620 lignes hors en-tête, aucune malformée) |

Sur cette machine (Windows, 8 Go, MinIO sous Docker), un micro-batch prend environ 10 s, au-delà du trigger
de 2 s. Spark enchaîne alors les micro-batchs sans pause, et le débit suit le producteur à 200 msg/s.

Limite connue : au démarrage des jobs de streaming Kafka sous Windows, Spark journalise une fois
`NullPointerException ... BlockManagerId.executorId()` (heartbeat émis avant l'enregistrement de l'exécuteur
local). Sans effet sur les données, comme le montrent les comptes ci-dessus.

## Silver : données nettoyées, typées, dédupliquées, pseudonymisées
Code : `src/fraudguard/silver/` ; règles dans `src/fraudguard/common/rules.py` et `common/pii.py`
(fonctions pures, partagées avec la couche speed).

| Table | Contenu | Écriture |
|---|---|---|
| `silver/transactions` | transactions valides (PaySim + Kafka), partition `event_date` | batch : overwrite ; stream : `MERGE` insert-only sur `transaction_id` |
| `silver/quarantine` | lignes rejetées + `_reject_reason` | batch : overwrite ; stream : append |
| `silver/customers`, `accounts`, `merchants` | état courant reconstruit depuis le CDC (`MERGE` ordonné par offset, suppression si `op='d'`) | `MERGE` |
| `silver_restricted/id_map` | correspondance identifiant clair -> clé pseudonymisée (accès restreint, droit à l'effacement) | `MERGE` |

Règles de rejet (`rejection_rules()`) : `missing_transaction_id`, `invalid_event_ts`, `invalid_type`,
`invalid_amount` (<= 0 ou > 1e8), `missing_account`, `invalid_label`. Déduplication : première occurrence par
`transaction_id` (ordre `event_ts`). Pseudonymisation : `sha2(PII_SALT || identifiant, 256)` pour
`account_id`, `nameOrig`, `nameDest`, `customer_id`. Les colonnes nom, prénom, e-mail, téléphone et CIN ne
franchissent pas la couche Bronze.

```powershell
.\.venv\Scripts\python -m fraudguard.silver.cdc                    # CDC -> silver.customers/accounts/merchants
.\.venv\Scripts\python -m fraudguard.silver.transactions --mode batch
.\.venv\Scripts\python -m fraudguard.silver.transactions --mode stream --timeout 120
.\.venv\Scripts\python -m fraudguard.silver.quality                # Great Expectations (code retour 1 si échec critique)
```

### Great Expectations (1.3, contexte fichier `quality/gx`)
- **Critiques** (échec = code retour 1, bloque le DAG) : non-nullité et unicité de `transaction_id`, `type` dans
  l'ensemble PaySim, `amount` dans [0 ; 1e8], `account_key` = 64 caractères hexadécimaux, `is_fraud` dans {0,1},
  `_source` connue ; clients : clé non nulle, unique, hexadécimale, région et segment connus, **aucune colonne PII**.
- **Avertissements** (`mostly`) : `new_balance_orig >= 0` (99 %), `old >= new` pour TRANSFER/CASH_OUT (95 %),
  `location` parmi les 12 régions.
- Data Docs : `quality/gx/uncommitted/data_docs/local_site/index.html`.

### Résultats de validation (20/12/2026, PaySim complet)
| Contrôle | Résultat |
|---|---|
| Entrée | 6 259 047 lignes PaySim (step < 601) + 91 104 messages Kafka |
| `silver.transactions` | 6 348 609 lignes valides, en 21 min 38 s (PC de 8 Go) |
| `silver.quarantine` | 1 222 lignes : date invalide 318, type inconnu 307, montant invalide 301, identifiant absent 296 |
| Great Expectations | 23 attentes sur 23 respectées (16 transactions, 7 clients), en 6 min 41 s |

### Résultats de validation (17/12/2026, échantillon synthétique)
| Contrôle | Résultat |
|---|---|
| `silver.customers` / `accounts` / `merchants` | 100 000 / 120 056 / 5 000 (les updates CDC sont fusionnés, pas empilés) |
| `silver.transactions` | 331 944 lignes valides |
| `silver.quarantine` | 1 222 lignes : `invalid_event_ts` 318, `invalid_type` 307, `invalid_amount` 301, `missing_transaction_id` 296 (anomalies injectées par le producteur) |
| Great Expectations | 16/16 attentes transactions et 7/7 attentes clients respectées |
