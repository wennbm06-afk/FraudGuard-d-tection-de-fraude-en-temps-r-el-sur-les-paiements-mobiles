# Limites du prototype

## Scores speed provisoires
La couche speed score chaque micro-batch (`foreachBatch`, déclenchement toutes les secondes) sans lire Delta : les
bénéficiaires connus et les transactions de la dernière heure sont gardés en mémoire (`speed/state.py`), chargés
depuis Silver au démarrage puis alimentés par le flux. Après un redémarrage, les transactions reçues depuis la
dernière mise à jour de Silver manquent donc à la vélocité et aux bénéficiaires connus. Les comptes et clients
(CDC) sont lus au démarrage. Les scores sont conservés dans `gold.fraud_scores` par un second flux, toutes les
5 minutes ; l'application les reçoit tout de suite par Kafka.
Le batch nocturne recalcule tout l'historique et **remplace** ces scores par un `MERGE` sur
`transaction_id` (`score_source = batch`) pour les périodes clôturées (`--lag-days 1`) : seuls les scores batch font
foi pour le reporting. Un score speed n'écrase jamais un score batch (condition du `MERGE`).

## Fuite de données de PaySim
Les colonnes de solde (`oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest`) rendent la fraude
presque triviale à prédire : dans PaySim, une fraude vide le compte et le solde destinataire n'est pas mis à jour.
Le modèle est donc évalué **avec et sans** ces variables (`docs/ml_results.md`) ; le modèle promu `@champion` est
celui **sans** soldes, plus honnête. La règle métier R06 (vidage de compte) exploite la même information de façon
explicite et explicable.

## Données simulées
- PaySim est un jeu synthétique (744 heures, ~0,13 % de fraudes, seulement sur TRANSFER et CASH_OUT).
- Les clients (Faker `fr_FR`, ~100 000) sont reliés aux `nameOrig` par une correspondance déterministe : les profils
  (âge, segment, région, plafond) sont plausibles mais sans lien causal avec la fraude.
- Sans le CSV PaySim, les tests utilisent un échantillon synthétique sans signal : les métriques y sont faibles
  (AUC-PR ≈ taux de base) et ne doivent pas être présentées comme des résultats.
- Les paiements saisis dans l'application portent `is_fraud = 0` : l'étiquette n'est connue qu'après enquête.

## Mono-nœud et ressources
Bronze et Silver portent sur PaySim complet (6,3 M de lignes) ; Gold et le modèle sur 20 % des comptes, avec tout
leur historique (`GOLD_ACCOUNT_SHARE=0.2`), faute de mémoire.

Tout tourne sur un poste (Spark `local[*]`, 4 Go de driver, un broker Kafka, une instance PostgreSQL). Les profils
Docker ne doivent pas être lancés ensemble (OpenMetadata seul). Pas de haute disponibilité, pas de réplication
Kafka (facteur 1), pas de reprise automatique hors des checkpoints Spark.

## Exactly-once
- **Kafka → Bronze (Delta)** : exactly-once effectif : le sink Delta de Structured Streaming est idempotent
  (offsets dans le checkpoint, identifiant de batch dans `_delta_log`).
- **Speed → `gold.fraud_scores`** : idempotent (MERGE sur `transaction_id`) : un micro-batch rejoué ne crée pas de doublon.
- **Speed → topics `fraud_alerts` / `fraud_scores_live`** : *at-least-once* (producteur sans transactions Kafka) :
  une alerte peut être publiée deux fois après une reprise ; l'API dédoublonne (`INSERT ... ON CONFLICT DO NOTHING`).
- **Producteur PaySim** : idempotence activée (`enable.idempotence=true`), pas de transactions.

## Modèle et décision
- Seuil choisi sur le jeu de test (maximisation du F1) : à recalibrer sur données réelles selon le coût d'un faux
  positif (client bloqué) et d'un faux négatif (perte).
- Explicabilité approchée (importance × écart standardisé), pas des valeurs SHAP exactes.
- Score de risque d'un compte : pondération experte, non apprise.

## Sécurité et conformité
- Pas de HTTPS ni de fournisseur d'identité (OIDC) : jetons HMAC signés, PBKDF2, TOTP, verrouillage, audit.
- Secrets dans `.env` (non versionné) : en production, coffre (Vault) et rotation.
- Effacement RGPD : suppression logique + `VACUUM` des fichiers Delta ; les sauvegardes externes ne sont pas traitées.
- Application mobile en PWA : push (Web Push) et biométrie (passkeys) standard du Web, mais HTTPS obligatoire
  hors `localhost` (reverse proxy non fourni) ; sur iPhone, le push exige l'installation sur l'écran d'accueil.
- Le push part avant la validation de la transaction SQL qui crée la notification : en cas d'échec rare de
  celle-ci, une notification push peut ne pas avoir d'équivalent dans l'application.
- Passkeys : attestation « none » (on ne vérifie pas le modèle d'authentificateur) ; suffisant pour un usage
  grand public, une banque pourrait restreindre aux authentificateurs certifiés FIDO (métadonnées MDS).
