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
*À compléter à l'étape 4.*

## Source 2 : topic `transactions` (flux temps réel)
*À compléter à l'étape 3.*
