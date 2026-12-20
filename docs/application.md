# Application FraudGuard : backend, interface web et application mobile

## Vue d'ensemble
| Composant | Technologie | Rôle |
|---|---|---|
| Backend | FastAPI (`src/fraudguard/api/`) | API REST sécurisée, flux temps réel (Server-Sent Events), moteur de dossiers d'enquête |
| Base de service | PostgreSQL `analytics` | copie légère de Gold (`kpi_daily`, `fraud_cube`, `fraud_scores`) exportée par `gold/serving.py` + tables applicatives |
| Interface web | HTML/CSS/JS modules, sans framework (`frontend/`) | espaces **administrateur** et **analyste risque** |
| Application mobile | **PWA** installable (manifeste + service worker) | espace **client** : paiement, historique, alertes |

L'API ne démarre aucune JVM : elle lit PostgreSQL et consomme le topic Kafka `fraud_scores_live`. Elle n'expose
**aucune donnée personnelle** à l'équipe risque : comptes et bénéficiaires apparaissent sous forme de clés
pseudonymisées (SHA-256 salé, `PII_SALT`), comme dans Gold.

Organisation du backend (`src/fraudguard/api/`), dépendances à sens unique `routers → services → core/db` :

| Dossier | Contenu |
|---|---|
| `core/` | sécurité (PBKDF2, jetons, TOTP), dépendances FastAPI (connexion, rôles, audit) |
| `db/` | schéma `analytics` : tables applicatives, migrations, comptes initiaux |
| `services/` | logique sans HTTP : sessions, passkeys, push, notifications, dossiers, fiche transaction, paiements, temps réel, risque, supervision |
| `routers/` | un fichier par domaine HTTP ; un routeur n'importe jamais un autre routeur |

```mermaid
flowchart LR
  C[Client PWA] -- POST /api/me/payments --> API
  API -- produce --> T[(Kafka transactions)]
  T --> S[Couche speed<br/>règles + features + modèle @champion<br/>+ règles métier + listes]
  S --> L[(fraud_scores_live)]
  S --> A[(fraud_alerts)]
  L --> API
  API -- SSE --> W[Analystes / admin]
  API -- notifications + push --> C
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
Le cache hors ligne du service worker, les passkeys et le push exigent HTTPS ou `localhost` : sur le
téléphone, passer par un reverse proxy HTTPS (ou un tunnel) et renseigner `WEBAUTHN_RP_ID` / `WEBAUTHN_ORIGINS`.
Sur le PC, ouvrir **http://localhost:8070** (et non 127.0.0.1 : une adresse IP ne peut pas porter de passkey).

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
| | Payer / Envoyer | les 5 types PaySim (paiement, envoi, retrait, dépôt, prélèvement ; un dépôt crédite le solde et ne consomme pas le plafond) ; saisie, verdict en direct (acceptée, en vérification, refusée) et temps de réponse |
| | Historique | opérations et statut (sans score ni règle : information réservée à la banque) |
| | Alertes | **« Est-ce bien vous ? »** sur chaque opération retenue ou bloquée : « oui » (signé par biométrie si une passkey existe) ou « non » |
| | Alertes | notifications : opération retenue ou refusée, résultat de la vérification ; aussi en **push** sur l'appareil |
| | Profil | informations du compte, notifications push, passkeys, mot de passe |

## Moteur de décision (`common/business_rules.py`)
La décision combine le **score du modèle** et des **règles métier** paramétrables (table `business_rules`) :

| Code | Règle | Action par défaut |
|---|---|---|
| R01_PLAFOND | montant sortant > facteur × plafond journalier (hors dépôts et hors historique PaySim, dont les montants ne sont pas à l'échelle des plafonds simulés) | BLOCK |
| R02_COMPTE_BLOQUE | compte émetteur bloqué ou suspendu (CDC `bank.accounts`) | BLOCK |
| R03_MONTANT_ELEVE | TRANSFER/CASH_OUT ≥ 500 000 MAD | REVIEW |
| R04_VELOCITE | plus de 5 opérations dans l'heure | REVIEW |
| R05_NOUVEAU_BENEFICIAIRE | premier envoi vers ce bénéficiaire ≥ 500 000 MAD (hors dépôts) | REVIEW |
| R06_VIDAGE_COMPTE | TRANSFER/CASH_OUT entre 95 % et 100 % du solde, ≥ 10 000 MAD | REVIEW |
| R07_HORAIRE_NOCTURNE | TRANSFER/CASH_OUT entre 0 h et 5 h (UTC), ≥ 20 000 MAD | REVIEW |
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
- **Passkeys** (WebAuthn / FIDO2, bibliothèque `webauthn`) : connexion sans mot de passe par empreinte, Face ID ou
  Windows Hello. Le serveur ne stocke que la clé publique ; vérification de l'utilisateur exigée (biométrie ou code
  de l'appareil), défi aléatoire à usage unique, lié à son objet et valable 2 min, compteur de signatures contrôlé
  (clone), origine vérifiée (résiste à l'hameçonnage). Une passkey vaut double authentification : le TOTP n'est pas
  redemandé. Gestion : menu utilisateur (équipe) ou Profil (client).
- **Journal d'audit** de toutes les actions sensibles (connexion, échec, règle, liste, dossier, utilisateur).
- Listes noire/blanche stockées sous forme de clés pseudonymisées, identifiant affiché masqué (`C6•••`).
- Décision automatisée soumise à revue humaine (RGPD art. 22) : toute opération REVIEW ouvre un dossier.

## « Est-ce bien vous ? » (confirmation par le titulaire)
Pour une décision REVIEW ou BLOCK, le client reçoit une notification (application + push) qui lui demande s'il est
l'auteur de l'opération ; la question apparaît uniquement dans Alertes (pas sur l'Accueil).

| Réponse | Effet |
|---|---|
| « Oui, c'est moi » | si le client a une passkey, la biométrie est **exigée** : signature d'un défi lié à cette transaction (`confirm:<id>`), inutilisable pour une autre opération ; réponse versée au dossier (`client_verified = true`) |
| « Non, ce n'est pas moi » | pas de vérification (signaler doit rester simple) ; dossier passé en **priorité haute** |

La réponse est unique, horodatée (`cases.client_answer`, `client_answered_at`), ajoutée à la chronologie
(événement `CLIENT`), auditée et poussée en direct à l'équipe risque (`event: client` sur le flux SSE). Elle
**ne débloque rien** : un fraudeur en possession du téléphone déverrouillé pourrait répondre « oui » ; la
décision reste à l'analyste, qui voit si la réponse a été signée par biométrie.

## Notifications push (Web Push)
- Chaque notification client est aussi envoyée en push (RFC 8030, VAPID RFC 8292, bibliothèque `pywebpush`), chiffrée
  de bout en bout : le service push du navigateur (FCM, Mozilla, Apple) ne lit pas le contenu.
- Configuration : `python -m fraudguard.api.services.push` génère `VAPID_PRIVATE_KEY` à copier dans `.env` (la clé
  publique en est dérivée) ; `VAPID_SUBJECT` = contact de l'exploitant. Sans clé, le push est désactivé.
- Activation par appareil depuis le Profil (bouton « Envoyer un test ») ; sur iPhone (iOS 16.4+), installer d'abord
  l'application sur l'écran d'accueil.
- Envoi dans un thread séparé (le scoring n'attend pas) ; abonnements expirés (404/410) supprimés ; adresse
  d'abonnement limitée à HTTPS vers un nom d'hôte public (pas d'IP, localhost ou nom interne : anti-SSRF).
- Contenu minimal (s'affiche sur l'écran verrouillé) ; un clic ouvre l'écran Alertes.
- Envoi HTTPS avec le magasin de certificats du système (`truststore`) : un antivirus ou proxy qui inspecte
  le HTTPS (certificat d'entreprise) ne bloque pas l'envoi vers Google (FCM). Côté navigateur, l'abonnement
  échoue avec un message clair au bout de 20 s si le service push ne répond pas.

## Factures (`bank.bills`)
`python -m fraudguard.ingestion.generate_bills` crée les factures du mois (1 à 3 par compte actif : électricité,
eau, internet, téléphonie, assurance), émises par des marchands de la base (catégories « factures » et « telecom »),
de façon déterministe (graine + mois). Dans l'application client, « Payer » publie un paiement marchand dans Kafka :
la facture passe « Paiement en cours », puis selon la décision de la couche speed « Payée » (APPROVE),
« Paiement en vérification » (REVIEW) ou « Paiement refusé » (BLOCK, à régler de nouveau). Le verdict de
l'analyste remplace la décision automatique dans les factures, l'historique et le plafond du client
(`FINAL_DECISION_SQL`) : opération légitime → « Payée », fraude confirmée → à régler. Routes :
`GET /api/me/bills`, `POST /api/me/bills/{id}/pay`.

## Application mobile Expo (`mobile/`)
Coque Expo SDK 58 : une WebView plein écran qui charge l'interface servie par l'API. L'adresse vient de
`EXPO_PUBLIC_FRAUDGUARD_URL`, sinon de l'hôte qui sert le bundle Expo (le PC) sur le port 8070. Les liens externes
s'ouvrent dans le navigateur, et un écran « Serveur injoignable » propose de réessayer. Lancement :
`cd mobile && npx expo start --lan`, puis scanner le QR avec Expo Go. Limite : en HTTP sur le réseau local,
les passkeys et le push web sont indisponibles (contexte non sécurisé) ; mot de passe + TOTP restent utilisables.

## Identité visuelle
Logo (`frontend/assets/icon.svg`) : bouclier (protection des paiements) traversé d'un tracé de signal (analyse en
temps réel), avec un point d'alerte ambre (fraude détectée). Lisible dès 16 px. Déclinaisons PNG générées à
partir du SVG : `icon-192/512` (manifeste), `icon-maskable-512` (Android, motif dans la zone sûre),
`apple-touch-icon` (iPhone), `badge-96` (silhouette monochrome de la barre de notifications Android).

## API REST (extrait ; documentation complète sur `/docs`)
| Méthode | Route | Rôle | Description |
|---|---|---|---|
| POST | `/api/auth/login` | public | `{username, password, otp?}` → jeton ; 401 `OTP_REQUIRED`, 423 verrouillé |
| GET | `/api/auth/me` | tous | profil courant |
| POST | `/api/auth/password` · `/api/auth/2fa/setup` · `/enable` · `/disable` | tous | mot de passe et 2FA |
| POST | `/api/auth/passkeys/login/options` · `/api/auth/passkeys/login` | public | connexion par passkey (défi puis signature) |
| GET/POST/DELETE | `/api/auth/passkeys` · `/register/options` · `/register` · `/{id}` | tous | passkeys de l'utilisateur |
| GET | `/api/push/key` | public | clé publique VAPID (`enabled: false` sans configuration) |
| POST | `/api/push/subscribe` · `/unsubscribe` · `/test` | tous | notifications push de l'appareil |
| GET | `/api/kpi` · `/api/cube` · `/api/stats/rules` | équipe | indicateurs, cube, efficacité des règles |
| GET | `/api/transactions` · `/api/transactions/{id}` | équipe | historique filtrable, fiche détaillée |
| GET/PATCH | `/api/cases` · `/api/cases/{id}` | équipe | dossiers d'enquête |
| GET | `/api/stream?token=` | équipe | flux SSE `event: score` et `event: client` |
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
| GET/POST | `/api/me/notifications` · `/api/me/notifications/read` | client | notifications (`pending` : confirmation attendue) |
| POST | `/api/me/transactions/{id}/confirm/options` · `/confirm` | client | « Est-ce bien vous ? » (`{answer: YES\|NO, challenge_id?, credential?}`) |

## Tables applicatives (`api/db/schema.py`, détail : [data_dictionary.md](data_dictionary.md#base-de-service-analytics))
`users`, `audit_log`, `cases` (+ réponse du client), `case_events`, `notifications` (+ `action`), `business_rules`,
`watchlists`, `live_scores`, `alerts`, `passkeys` (clés publiques), `webauthn_challenges` (défis, 2 min),
`push_subscriptions` (un abonnement par appareil) ; vue `transactions_history` = `fraud_scores` (batch, fait foi) ∪ `live_scores` (speed, provisoires).

## Limites et perspectives
- Application mobile en PWA, avec push et biométrie (passkeys) standard du Web ; une application native
  (Flutter / React Native) reste possible : l'API REST est déjà prête pour ce client.
- Le paiement simulé porte `is_fraud = 0` : l'étiquette n'est connue qu'après enquête.
- HTTPS à mettre en place (reverse proxy) avant toute exposition hors du poste.
