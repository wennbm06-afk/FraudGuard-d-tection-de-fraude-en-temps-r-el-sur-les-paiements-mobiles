# Dictionnaire de données

Légende : 🔒 **PII** = donnée personnelle identifiante. Elle reste confinée à la source `bank`, aux topics CDC
et à Bronze ; elle est supprimée ou pseudonymisée (SHA-256 salé, `PII_SALT`) dès Silver, et elle est
**interdite en Gold**.

## Source 3 : base PostgreSQL `bank` (CDC Debezium)
Générée par `python -m fraudguard.ingestion.generate_customers` (Faker `fr_FR`, graine fixe 42, donc
reproductible) : 100 000 clients, environ 120 000 comptes (20 % des clients en ont deux) et 5 000 marchands.
Toutes les données sont **fictives**. L'option `--updates` simule des modifications continues : plafonds
(50 %), statuts de compte (20 %) et déménagements (30 %).

### `customers`
| Colonne | Type | PII | Description |
|---|---|---|---|
| `customer_id` | TEXT (PK) | identifiant interne | `CUS-0000001` ... ; à pseudonymiser en Silver |
| `first_name` | TEXT | 🔒 | Prénom |
| `last_name` | TEXT | 🔒 | Nom |
| `phone` | TEXT | 🔒 | Mobile au format marocain `+2126xxxxxxxx` / `+2127xxxxxxxx` |
| `email` | TEXT | 🔒 | Adresse e-mail |
| `cin` | TEXT (UNIQUE) | 🔒 | Numéro de carte d'identité nationale (format `AB123456`) |
| `region` | TEXT | non (quasi-identifiant faible) | Une des 12 régions du Maroc |
| `segment` | TEXT | non | `etudiant`, `particulier`, `premium`, `professionnel` |
| `opened_at` | DATE | non | Date d'entrée en relation |
| `updated_at` | TIMESTAMPTZ | non | Horodatage de la dernière modification |

### `accounts`
| Colonne | Type | PII | Description |
|---|---|---|---|
| `account_id` | TEXT (PK) | identifiant interne | `ACC-0000001` ... ; à pseudonymiser en Silver |
| `customer_id` | TEXT (FK) | identifiant interne | Titulaire du compte |
| `daily_limit` | NUMERIC(12,2) | non | Plafond journalier en MAD (plage selon le segment) |
| `status` | TEXT | non | `ACTIVE` (96 %), `BLOCKED` (3 %), `CLOSED` (1 %) |
| `opened_at` | DATE | non | Date d'ouverture du compte |
| `updated_at` | TIMESTAMPTZ | non | Dernière modification |

### `merchants`
| Colonne | Type | PII | Description |
|---|---|---|---|
| `merchant_id` | TEXT (PK) | non | `MER-00001` ... |
| `name` | TEXT | non (personne morale) | Raison sociale fictive |
| `category` | TEXT | non | Catégorie (alimentation, telecom, transport, ...) |
| `region` | TEXT | non | Région du Maroc |
| `created_at` | DATE | non | Date de création |
| `updated_at` | TIMESTAMPTZ | non | Dernière modification |

### `paysim_account_map` (hors CDC)
| Colonne | Type | PII | Description |
|---|---|---|---|
| `paysim_name` | TEXT (PK) | non | `nameOrig` de PaySim (identifiant synthétique) |
| `account_id` | TEXT (FK) | identifiant interne | Compte associé |

Correspondance **déterministe** : `account = ACC-(SHA-256(nameOrig)[0:8] mod nb_comptes + 1)`
(`fraudguard.common.ids.paysim_account_id`). Le batch (via la table) et le producteur temps réel (via la
fonction) obtiennent donc le même compte. La table n'est chargée que si le CSV PaySim est présent dans `data/raw/`.

## Topics CDC Debezium
Connecteur `bank-connector` (`docker/connect/bank-connector.json`, enregistré par
`python -m fraudguard.ingestion.register_debezium`) : plugin `pgoutput`, préfixe `bank`, slot
`debezium_bank`, publication `dbz_bank_publication`, snapshot initial puis flux continu.

| Topic | Table | Clé du message |
|---|---|---|
| `bank.public.customers` | customers | `{"customer_id": ...}` |
| `bank.public.accounts` | accounts | `{"account_id": ...}` |
| `bank.public.merchants` | merchants | `{"merchant_id": ...}` |

Valeur (JSON sans schéma, enveloppe Debezium) :

| Champ | Description |
|---|---|
| `before` | Ligne avant modification (`REPLICA IDENTITY FULL`), `null` pour `c` et `r` |
| `after` | Ligne après modification, `null` pour `d` |
| `op` | `r` = lecture du snapshot, `c` = insertion, `u` = mise à jour, `d` = suppression |
| `source` | Métadonnées : `lsn`, `txId`, `ts_ms` (horodatage du commit), `table`, `snapshot` |
| `ts_ms` | Horodatage de traitement par Debezium |

Encodage des types (paramètres par défaut de Debezium + `decimal.handling.mode=double`) :
- `DATE` donne un entier, le nombre de **jours depuis le 1970-01-01** (ex. `19327` = 2022-12-01) ;
- `TIMESTAMPTZ` donne une chaîne ISO-8601 UTC ;
- `NUMERIC` donne un `double`.

Les topics CDC contiennent les PII en clair : leur accès est réservé à l'ingestion (Bronze). La
pseudonymisation a lieu en Silver.

## Source 1 : PaySim (batch historique)
Fichier `PS_20174392719_1491204439457_log.csv` (6 362 620 lignes, 744 steps d'une heure). Bronze :
`bronze/paysim_raw` (colonnes d'origine + `_ingestion_ts`, `_source='paysim_csv'`, `_file_name`, partition `day`).
Le batch Silver prend les steps `< PAYSIM_STREAM_FROM_STEP` ; `event_ts = PAYSIM_EPOCH + (step - 1) h`,
`transaction_id = 'ps-' || sha2(ligne)` (déterministe, donc idempotent).

### `silver/transactions` (aucune PII)
| Colonne | Type | Description |
|---|---|---|
| transaction_id | string | identifiant unique (clé de MERGE) |
| event_ts / event_date | timestamp / date | horodatage UTC / partition |
| step | int | heure PaySim (1..744) |
| type | string | PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT |
| amount | double | montant (MAD) |
| account_key, orig_key, dest_key | string | SHA-256 salé de `account_id`, `nameOrig`, `nameDest` |
| dest_is_merchant | boolean | `nameDest` commence par `M` |
| old/new_balance_orig, old/new_balance_dest | double | soldes PaySim (**fuite de données**, voir docs/ml_results.md) |
| is_fraud, is_flagged_fraud | int | étiquette PaySim, règle PaySim > 200 000 |
| channel, location | string | canal (app/ussd/web/agent), région marocaine |
| _source, _silver_ts | string, timestamp | lignage |

### `gold/features`
Colonnes de `silver/transactions` + `hour_of_day`, `tx_count_1h`, `tx_amount_1h` (fenêtre glissante d'une heure
par `account_key`, transaction courante exclue), `is_new_beneficiary`, `customer_tenure_days`, `amount_to_limit`,
`segment`, `customer_region`.

### `gold/fraud_scores`
`transaction_id`, `event_ts`, `event_date`, `fraud_score` (probabilité), `prediction` (seuil du modèle),
`model_version`, `score_source` (`speed` | `batch`), `scored_at`, `latency_ms`, `amount`, `type`, `is_fraud`.

## Source 2 : topic `transactions` (flux temps réel)
Producteur : `python -m fraudguard.ingestion.producer`. Il rejoue les lignes PaySim dont `step >=
PAYSIM_STREAM_FROM_STEP` (601 par défaut, soit les 6 derniers jours). Les steps 1 à 600 forment l'historique
batch, ce qui évite de mélanger les deux couches. Topic à 3 partitions (création idempotente), clé = `account_id`
(toutes les transactions d'un compte vont dans la même partition, donc l'ordre par compte est conservé),
JSON UTF-8, `acks=all` et producteur idempotent.

Schéma : `fraudguard.common.schemas.TRANSACTION_SCHEMA` (Spark) et
[`docs/schemas/transaction.schema.json`](schemas/transaction.schema.json) (JSON Schema) ; un test vérifie
qu'ils restent alignés.

| Champ | Type | Origine | Description |
|---|---|---|---|
| `transaction_id` | string (UUID v4) | enrichi | Identifiant unique, clé de déduplication en Silver |
| `event_ts` | string ISO-8601 UTC | enrichi | Horodatage **réel** d'émission (base de la latence de bout en bout) |
| `step` | int | PaySim `step` | Heure de simulation d'origine |
| `type` | string | PaySim `type` | CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER |
| `amount` | double | PaySim `amount` | Montant |
| `name_orig` | string | PaySim `nameOrig` | Émetteur PaySim (identifiant synthétique) |
| `account_id` | string | enrichi | Compte `bank` : `fraudguard.common.ids.paysim_account_id(nameOrig)` ; identifiant interne, pseudonymisé en Silver |
| `old_balance_orig`, `new_balance_orig` | double | PaySim | Soldes émetteur avant/après (**fuite de données**, voir étape 7) |
| `name_dest` | string | PaySim `nameDest` | Bénéficiaire (`C...` client, `M...` marchand) |
| `old_balance_dest`, `new_balance_dest` | double | PaySim | Soldes bénéficiaire avant/après |
| `is_fraud` | int 0/1 | PaySim `isFraud` | **Label** : sert uniquement à l'évaluation (faux positifs, KPI), jamais de feature |
| `is_flagged_fraud` | int 0/1 | PaySim `isFlaggedFraud` | Règle d'origine de PaySim (transfert > 200 000) |
| `channel` | string | enrichi (simulé) | `app` 60 %, `ussd` 20 %, `web` 10 %, `agent` 10 % |
| `location` | string | enrichi (simulé) | Région du Maroc (mêmes poids que les clients) |

Anomalies injectables (`--inject-anomalies 0.02`, soit 2 % des messages, réparties uniformément) pour tester la
qualité en Silver :

| Anomalie | Effet | Règle Silver attendue |
|---|---|---|
| `duplicate` | même message (même `transaction_id`) envoyé deux fois | déduplication |
| `negative_amount` | `amount < 0` | quarantaine |
| `unknown_type` | `type = "UNKNOWN"` | quarantaine |
| `missing_id` | `transaction_id = null` | quarantaine |
| `bad_timestamp` | `event_ts = "not-a-timestamp"` | quarantaine |

Métriques Prometheus (`http://127.0.0.1:8000/metrics`, scrapées via `host.docker.internal:8000`) :
`fraudguard_producer_messages_total{topic}` (messages acquittés), `fraudguard_producer_errors_total{topic}`,
`fraudguard_producer_anomalies_total{kind}`, `fraudguard_producer_target_rate` et
`fraudguard_producer_actual_rate` (débit sur une fenêtre de 10 s).

### Échantillon synthétique (tests uniquement)
`python -m fraudguard.ingestion.paysim_sample --rows 300000` écrit `data/raw/paysim_sample.csv` au format
PaySim. Ses distributions sont grossières : il sert à tester la chaîne quand le vrai CSV est absent, jamais
à entraîner ou évaluer un modèle.

## Base de service `analytics`
Base PostgreSQL lue par l'API et Superset. **Aucune PII** : comptes et bénéficiaires sous forme de clés
pseudonymisées, comme en Gold. Tables Gold exportées par `gold/serving.py` (remplacées à chaque export) :
`kpi_daily`, `fraud_cube`, `fraud_scores`. Tables applicatives (`api/db/schema.py`, jamais écrasées) :

| Table | Rôle | Colonnes principales |
|---|---|---|
| `live_scores` | tous les scores speed reçus de `fraud_scores_live` | `transaction_id` (PK), `account_key`, `dest_key`, `event_ts`, `type`, `amount`, `channel`, `location`, `score`, `decision` (`APPROVE`/`REVIEW`/`BLOCK`), `decision_reason`, `rule_hits`, `top_factors`, `model_version` |
| `alerts` | décisions REVIEW / BLOCK | mêmes colonnes que `live_scores` |
| `payment_requests` | paiements envoyés depuis l'application, affichés « En cours d'analyse » jusqu'à la décision speed (effacés par la procédure RGPD) | `transaction_id` (PK), `account_key` (pseudonymisé), `type`, `amount`, `channel`, `location`, `submitted_at` |
| `transactions_history` (vue) | historique consolidé | `fraud_scores` (batch, fait foi) ∪ `live_scores` absents du batch, + `score_source` |
| `users` | comptes de l'application | `username`, `full_name`, `password_hash` (PBKDF2), `role` (`admin`/`analyst`/`client`), `account_id` (client), `active`, `failed_attempts`, `locked_until`, `totp_secret`, `totp_enabled` |
| `passkeys` | passkeys WebAuthn | `username` (FK, cascade), `credential_id` (unique), `public_key` (COSE), `sign_count`, `device`, `created_at`, `last_used` |
| `webauthn_challenges` | défis à usage unique (2 min) | `id`, `username`, `purpose` (`register`, `login`, `confirm:<transaction_id>`), `challenge`, `expires_at` |
| `push_subscriptions` | un abonnement push par appareil | `endpoint` (PK), `username` (FK, cascade), `p256dh`, `auth` |
| `cases` | dossiers d'enquête | `transaction_id` (PK), `status` (`NEW`/`IN_PROGRESS`/`CONFIRMED_FRAUD`/`FALSE_POSITIVE`), `priority`, `assignee`, `opened_at`, `closed_at`, `client_answer` (`YES`/`NO`), `client_verified`, `client_answered_at` |
| `case_events` | chronologie des dossiers | `transaction_id` (FK), `ts`, `username`, `event` (`OPENED`/`STATUS`/`ASSIGN`/`COMMENT`/`CLIENT`), `from_value`, `to_value`, `comment` |
| `notifications` | notifications des clients | `username`, `ts`, `level`, `title`, `body`, `transaction_id`, `action` (`CONFIRM` : « Est-ce bien vous ? »), `read_at` |
| `audit_log` | journal d'audit | `ts`, `username`, `role`, `action`, `target`, `details` (JSON), `ip` |
| `business_rules` | règles métier paramétrables | `code` (PK), `name`, `description`, `action` (`REVIEW`/`BLOCK`), `params` (JSON), `enabled`, `severity`, `updated_by`, `updated_at` |
| `watchlists` | listes noire / blanche | `list_type` (`BLACK`/`WHITE`), `entity_type` (`ACCOUNT`/`BENEFICIARY`), `value_key` (clé pseudonymisée), `label` (masqué), `reason`, `created_by`, `expires_at` |

### Factures (`bank.bills`, hors CDC)
| Colonne | Description |
|---|---|
| `bill_id` (PK) | `FAC-AAAAMM-nnnnnnn` |
| `account_id` | compte débité (FK `accounts`, effacé en cascade avec le compte) |
| `merchant_id` | émetteur de la facture (FK `merchants`, catégories `factures` / `telecom`) |
| `service`, `reference`, `period` | type de service, référence client chez l'émetteur, mois facturé |
| `amount`, `due_date` | montant (MAD) et échéance |
| `status` | `UNPAID` → `PENDING` (paiement envoyé) → `PAID` (accepté) ; retour à `UNPAID` si bloqué |
| `transaction_id`, `last_decision`, `paid_at` | paiement Kafka associé, dernière décision anti-fraude, date de paiement |
