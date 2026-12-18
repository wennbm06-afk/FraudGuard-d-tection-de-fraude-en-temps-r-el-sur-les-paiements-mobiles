# Application FraudGuard : backend, interface web et application mobile

## Vue d'ensemble
| Composant | Technologie | Rôle |
|---|---|---|
| Backend | FastAPI (`src/fraudguard/api/`) | API REST sécurisée, flux temps réel (Server-Sent Events), moteur de dossiers d'enquête |
| Base de service | PostgreSQL `analytics` | copie légère de Gold (`kpi_daily`, `fraud_cube`, `fraud_scores`) exportée par `gold/serving.py` + tables applicatives |
| Interface web | HTML/CSS/JS modules, sans framework (`api/static/`) | espaces **administrateur** et **analyste risque** |
| Application mobile | **PWA** installable (manifeste + service worker) | espace **client** : paiement, historique, alertes |

L'API ne démarre aucune JVM : elle lit PostgreSQL et consomme le topic Kafka `fraud_scores_live`. Elle n'expose
**aucune donnée personnelle** à l'équipe risque : comptes et bénéficiaires apparaissent sous forme de clés
pseudonymisées (SHA-256 salé, `PII_SALT`), comme dans Gold.

```mermaid
flowchart LR
  C[Client PWA] -- POST /api/me/payments --> API
  API -- produce --> T[(Kafka transactions)]
  T --> S[Couche speed<br/>règles + features + modèle @champion<br/>+ règles métier + listes]
  S --> L[(fraud_scores_live)]
  S --> A[(fraud_alerts)]
  L --> API
  API -- SSE --> W[Analystes / admin]
  API -- notifications --> C
  G[(Gold Delta)] -- gold.serving --> PG[(PostgreSQL analytics)]
  PG --> API
```

## Lancer
```powershell
.\tasks.ps1 up-core                                        # Kafka, PostgreSQL, MinIO
.\.venv\Scripts\python -m fraudguard.gold.serving          # export Gold -> analytics (après le batch)
.\.venv\Scripts\python -m fraudguard.api --host 0.0.0.0    # http://127.0.0.1:8070 , OpenAPI : /docs
```
Ou en conteneur : `docker compose --profile core --profile app up -d` (image `docker/app/Dockerfile`, 512 Mo).

Comptes créés au premier démarrage à partir de `.env` (jamais dans le code) : `APP_ADMIN_USER/APP_ADMIN_PASSWORD`,
`APP_ANALYST_USER/...`, `APP_CLIENT_USER/...` relié au compte bancaire `APP_CLIENT_ACCOUNT`.

Sur le téléphone (même Wi-Fi) : `http://<IP du PC>:8070`, puis « Ajouter à l'écran d'accueil ». Autoriser le port :
`New-NetFirewallRule -DisplayName FraudGuard -Direction Inbound -LocalPort 8070 -Protocol TCP -Action Allow`.
Le cache hors ligne du service worker exige HTTPS ou `localhost`.

## Rôles et écrans
| Espace | Écran | Contenu |
|---|---|---|
| Analyste + admin | Tableau de bord | KPI (transactions, bloquées, en vérification, rappel, précision, montant protégé), activité 24 h temps réel, courbes, efficacité des règles |
| | Dossiers d'enquête | file des alertes (NEW → IN_PROGRESS → CONFIRMED_FRAUD / FALSE_POSITIVE), priorité, affectation, commentaire obligatoire à la clôture |
| | Historique | toutes les transactions (batch + speed) : filtres, tri, pagination, export CSV ; fiche détaillée |
| | Fiche transaction | jauge de score, motif de décision, règles déclenchées, **« Pourquoi ce score ? »** (3 facteurs principaux), dossier et chronologie, autres opérations du compte, boutons liste noire/blanche et profil de risque |
| | Comptes à risque | score de risque 0-100 par compte (30 jours), profil détaillé |
| | Listes noire / blanche | ajout (identifiant pseudonymisé dès la saisie), motif, durée de validité, retrait |
| | Analyse OLAP | coupes du cube (type, heure, segment, région) |
| | Modèle ML | version `@champion`, métriques, comparaison avec/sans soldes, seuil |
| | Simulateur | injection d'une transaction de test dans Kafka |
| | Rapport d'activité | synthèse imprimable (PDF via « Imprimer ») sur une période |
| Admin | Règles métier | activation, action (REVIEW/BLOCK), paramètres, réinitialisation ; prises en compte par le scoring en moins de 60 s |
| | Utilisateurs | création, rôle, désactivation, réinitialisation du mot de passe, état du verrouillage et de la 2FA |
| | Journal d'audit | connexions, échecs, modifications de règles, de listes, de dossiers |
| | Supervision | état de PostgreSQL, Kafka (messages, retard du consommateur), MLflow, MinIO, couche speed, producteur |
| Client (mobile) | Accueil | plafond journalier restant, dernières opérations, opérations bloquées du jour |
| | Payer / Envoyer | saisie, verdict en direct (acceptée, en vérification, refusée) et temps de réponse |
| | Historique | opérations et statut (sans score ni règle : information réservée à la banque) |
| | Alertes | notifications : opération retenue ou refusée, résultat de la vérification |
| | Profil | informations du compte, mot de passe |

## Moteur de décision (`common/business_rules.py`)
La décision combine le **score du modèle** et des **règles métier** paramétrables (table `business_rules`) :

| Code | Règle | Action par défaut |
|---|---|---|
| R01_PLAFOND | montant > facteur × plafond journalier du client | BLOCK |
| R02_COMPTE_BLOQUE | compte émetteur bloqué ou suspendu (CDC `bank.accounts`) | BLOCK |
| R03_MONTANT_ELEVE | TRANSFER/CASH_OUT ≥ 200 000 MAD | REVIEW |
| R04_VELOCITE | plus de 5 opérations dans l'heure | REVIEW |
| R05_NOUVEAU_BENEFICIAIRE | premier envoi vers ce bénéficiaire ≥ 50 000 MAD | REVIEW |
| R06_VIDAGE_COMPTE | opération ≥ 95 % du solde | REVIEW |
| R07_HORAIRE_NOCTURNE | entre 0 h et 5 h, ≥ 20 000 MAD | REVIEW |
| R08_NOUVEAU_CLIENT | client de moins de 30 jours, ≥ 20 000 MAD | REVIEW |
| R09_LISTE_NOIRE | compte ou bénéficiaire en liste noire | BLOCK |
| W01_LISTE_BLANCHE | bénéficiaire de confiance : neutralise les règles REVIEW | (jamais de blocage) |

Décision : **BLOCK** si une règle bloquante se déclenche ou si `score ≥ seuil` ; sinon **APPROVE** si le
bénéficiaire est en liste blanche ; sinon **REVIEW** si une règle se déclenche ou si `score ≥ seuil / 2` ;
sinon **APPROVE**. La même fonction `apply_rules` est appelée par le batch (`gold/reconcile.py`) et par le
streaming (`speed/score_stream.py`) : aucune logique dupliquée.

**Explicabilité** (`ml/explain.py`) : pour chaque transaction, contribution de chaque variable = importance
dans le modèle × |écart à la moyenne en écarts-types| ; les trois plus fortes sont stockées dans `top_factors`
(par ex. « vidage du compte », « montant élevé », « vélocité élevée (1 h) »).

**Score de risque d'un compte** (0-100, 30 jours) : 35 × score maximal du modèle + 25 si au moins une
opération bloquée + 15 si au moins une mise en vérification + 25 si une fraude a été confirmée par un analyste.
Élevé ≥ 60, moyen ≥ 30.

**Boucle de rétroaction** (`ml/feedback.py`) : les verdicts des analystes (dossiers clôturés) remplacent
l'étiquette PaySim lors du réentraînement nocturne (`label_source = analyst`) ; le nombre d'étiquettes utilisées
est tracé dans MLflow (`analyst_labels`).

## Sécurité
- Mots de passe hachés PBKDF2-SHA256 (240 000 itérations, sel aléatoire) ; jetons signés HMAC-SHA256 (`API_SECRET_KEY`), durée 12 h.
- Contrôle d'accès par rôle sur chaque route (`deps.require`) ; un client ne voit que son propre compte.
- **Verrouillage** après 5 échecs pendant 15 min (HTTP 423) ; déverrouillage par l'administrateur.
- **Double authentification TOTP** (RFC 6238, compatible Google/Microsoft Authenticator) activable depuis le menu utilisateur.
- **Journal d'audit** de toutes les actions sensibles (connexion, échec, règle, liste, dossier, utilisateur).
- Listes noire/blanche stockées sous forme de clés pseudonymisées, identifiant affiché masqué (`C6•••`).
- Décision automatisée soumise à revue humaine (RGPD art. 22) : toute opération REVIEW ouvre un dossier.

## API REST (extrait ; documentation complète sur `/docs`)
| Méthode | Route | Rôle | Description |
|---|---|---|---|
| POST | `/api/auth/login` | public | `{username, password, otp?}` → jeton ; 401 `OTP_REQUIRED`, 423 verrouillé |
| GET | `/api/auth/me` | tous | profil courant |
| POST | `/api/auth/password` · `/api/auth/2fa/setup` · `/enable` · `/disable` | tous | mot de passe et 2FA |
| GET | `/api/kpi` · `/api/cube` · `/api/stats/rules` | équipe | indicateurs, cube, efficacité des règles |
| GET | `/api/transactions` · `/api/transactions/{id}` | équipe | historique filtrable, fiche détaillée |
| GET/PATCH | `/api/cases` · `/api/cases/{id}` | équipe | dossiers d'enquête |
| GET | `/api/stream?token=` | équipe | flux SSE `event: score` |
| POST | `/api/simulate` | équipe | transaction de test |
| GET | `/api/model` | équipe | modèle `@champion` |
| GET/POST/DELETE | `/api/watchlists` | équipe | listes noire/blanche |
| GET | `/api/accounts/risk` · `/api/accounts/{key}` | équipe | comptes à risque, profil |
| GET | `/api/reports/summary?date_from=&date_to=` | équipe | rapport d'activité |
| GET | `/api/system` | équipe | supervision |
| GET/PUT/POST | `/api/admin/rules[...]` | admin | règles métier |
| GET/POST/PATCH | `/api/admin/users[...]` · GET `/api/admin/audit` | admin | utilisateurs, audit |
| GET | `/api/me/account` · `/api/me/transactions` | client | compte et opérations |
| POST/GET | `/api/me/payments` · `/api/me/payments/{id}` | client | paiement et suivi de la décision |
| GET/POST | `/api/me/notifications` · `/api/me/notifications/read` | client | notifications |

## Tables applicatives (`api/schema.py`)
`users`, `audit_log`, `cases`, `case_events`, `notifications`, `business_rules`, `watchlists`, `live_scores`,
`alerts` ; vue `transactions_history` = `fraud_scores` (batch, fait foi) ∪ `live_scores` (speed, provisoires).

## Limites et perspectives
- Application mobile en PWA : une application native (Flutter / React Native) avec notifications push
  (FCM/APNs) et biométrie est la suite naturelle ; l'API REST est déjà prête pour ce client.
- Le paiement simulé porte `is_fraud = 0` : l'étiquette n'est connue qu'après enquête.
- HTTPS à mettre en place (reverse proxy) avant toute exposition hors du poste.
