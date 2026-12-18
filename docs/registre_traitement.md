# Registre des activités de traitement (RGPD art. 30 / loi marocaine 09-08)

> Prototype académique : les données sont **synthétiques** (PaySim + clients Faker). Le registre
> décrit le traitement tel qu'il serait déclaré pour un déploiement réel.

| Rubrique | Contenu |
|---|---|
| Traitement | Détection de fraude en temps réel sur les paiements mobiles (FraudGuard) |
| Responsable | Établissement de paiement (fictif) ; DPO : à désigner |
| Finalité | Prévenir et détecter la fraude aux paiements, alerter l'équipe risque, piloter le risque |
| Base légale | Intérêt légitime (lutte contre la fraude) et obligation légale (LCB-FT) |
| Personnes concernées | Clients titulaires de comptes de paiement mobile, bénéficiaires |
| Catégories de données | Identité (nom, prénom, CIN), contact (e-mail, téléphone), région, segment, comptes et plafonds, transactions (montant, type, canal, horodatage), scores de fraude |
| Données sensibles | Aucune (art. 9) |
| Destinataires | Équipe risque (Gold, application), data engineers (Silver), aucun tiers |
| Transferts hors UE / Maroc | Aucun (tout est hébergé localement : MinIO, PostgreSQL, Kafka) |
| Décision automatisée | Le score bloque provisoirement un paiement ; **revue humaine** via l'application (confirmer / faux positif), conformément à l'art. 22 |

## Minimisation et pseudonymisation par couche
| Couche | Identifiants | PII en clair |
|---|---|---|
| `bank` (PostgreSQL, source) | clairs | oui (nom, e-mail, téléphone, CIN) |
| Bronze | clairs (copie brute, accès restreint) | oui (CDC `customers`) |
| Silver | SHA-256 salé (`PII_SALT`, hors dépôt) | **non** : colonnes PII supprimées, contrôlé par Great Expectations (`expect_table_columns_to_match_set`) |
| `silver_restricted/id_map` | correspondance clair → clé | identifiants techniques uniquement ; réservé à l'équipe risque |
| Gold, base `analytics`, API, application | clés pseudonymisées, agrégats | **non** |

## Durées de conservation
| Donnée | Durée | Mécanisme |
|---|---|---|
| Topic Kafka `transactions` | 7 jours | rétention Kafka par défaut |
| Bronze | 13 mois | purge par partition `day` / `_ingestion_date` + VACUUM |
| Silver / Gold transactions et scores | 5 ans (obligation LCB-FT) | partition `event_date` |
| Anciennes versions Delta | 7 jours | DAG `fraudguard_maintenance` (VACUUM 168 h) |
| Alertes et feedback analystes | 5 ans | base `analytics` |

## Droits des personnes
- **Effacement** (art. 17) : `python -m fraudguard.governance.erase_customer CUS-0000042 [--dry-run] [--vacuum]`
  supprime le client dans `bank` (propagé par CDC `op='d'`), dans Silver/Gold (DELETE Delta sur ses clés
  recalculées), dans `id_map` et dans la base `analytics`. `--vacuum` purge immédiatement les anciens
  fichiers Parquet ; sinon le VACUUM hebdomadaire s'en charge sous 7 jours.
  Limite : l'obligation LCB-FT peut primer sur l'effacement des transactions (à arbitrer par le DPO).
- **Accès / rectification** : depuis `bank` (source de vérité) ; la rectification est propagée par le CDC.

## Mesures de sécurité
- Secrets uniquement dans `.env` (gitignoré) ; connecteur Debezium via `EnvVarConfigProvider` (aucun mot de passe dans l'API REST de Kafka Connect).
- MinIO à moindre privilège (`scripts/minio_policies.sh`) : utilisateur `analyst` en lecture seule sur `gold/`,
  **refus explicite** sur `bronze/` et `silver_restricted/` (vérifié : *Access Denied*) ; utilisateur `pipeline` en lecture/écriture.
- Catalogue OpenMetadata (profil `gov`) : tags `PII.Sensitive` sur les colonnes Bronze/`bank` concernées, lignage Bronze → Silver → Gold.
- Journalisation : logs applicatifs (`logging`), historique Delta (`DESCRIBE HISTORY`) pour l'audit des suppressions.
