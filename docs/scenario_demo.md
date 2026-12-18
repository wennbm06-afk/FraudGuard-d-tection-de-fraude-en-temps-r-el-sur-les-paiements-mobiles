# Scénario de démonstration (10 minutes)

Objectif : montrer devant le jury le chemin complet d'un paiement mobile, de la saisie au verdict en moins de
5 s, puis le travail de l'équipe risque et la gouvernance. Préparer la machine 15 min avant.

## Préparation (avant la soutenance)
```powershell
.\tasks.ps1 up-core                                           # Kafka, PostgreSQL, MinIO, Debezium
.\.venv\Scripts\python -m fraudguard.ml.mlflow_server         # MLflow (http://127.0.0.1:5000)
.\.venv\Scripts\python -m fraudguard.gold.serving             # Gold -> PostgreSQL analytics
.\.venv\Scripts\python -m fraudguard.api --host 0.0.0.0       # application (http://127.0.0.1:8070)
.\.venv\Scripts\python -m fraudguard.speed.score_stream       # couche speed (métriques :8001)
.\.venv\Scripts\python -m fraudguard.ingestion.producer --rate 20   # flux de fond (métriques :8000)
```
Ouvrir trois onglets : analyste (`analyste`), administrateur (`admin`), et le téléphone (ou la vue mobile
du navigateur, F12 → mode appareil) connecté en `client`. Vérifier l'écran **Supervision** : tout au vert.

## Déroulé
| Min. | Écran | Action | Message clé |
|---|---|---|---|
| 0-1 | Architecture (slide) | Lambda en médaillon : Bronze → Silver → Gold, batch qui fait foi, speed provisoire | « une seule logique métier, `common/`, appelée par les deux couches » |
| 1-2 | Analyste → Tableau de bord | KPI, activité 24 h qui bouge en direct (SSE) | le flux Kafka est scoré en continu |
| 2-3 | Client (mobile) → Payer | paiement marchand de 150 MAD | verdict **acceptée** en ~1-2 s, temps affiché |
| 3-4 | Client → Envoyer | TRANSFER de 250 000 MAD qui vide le compte vers un nouveau bénéficiaire | verdict **refusée** ou **en vérification** ; une notification arrive dans « Alertes » |
| 4-5 | Client → « Est-ce bien vous ? » | répondre « Non, ce n'est pas moi » (ou « Oui » avec l'empreinte / Windows Hello) ; notification push sur le téléphone | le client participe à la détection ; la biométrie ne quitte pas l'appareil |
| 4-5 | Analyste → toast + Dossiers | le dossier apparaît en tête (priorité haute), réponse du client dans la fiche | ouverture automatique d'un dossier : revue humaine (RGPD art. 22) |
| 5-6 | Fiche transaction | jauge de score, règles R03/R05/R06, **« Pourquoi ce score ? »** | décision explicable : modèle + règles métier |
| 6-7 | Fiche → « Bénéficiaire en liste noire » | motif, 30 jours | rejouer un petit envoi vers ce bénéficiaire : **refusé** par R09 en moins de 60 s |
| 7-8 | Dossier → « Confirmer la fraude » | commentaire obligatoire | le client reçoit la notification ; le verdict servira au réentraînement nocturne |
| 8-9 | Admin → Règles métier | baisser R03 à 100 000 MAD ; Journal d'audit | règles paramétrables sans redéploiement, traçabilité |
| 9-10 | Rapport d'activité → Imprimer | PDF de synthèse ; Modèle ML (AUC-PR avec/sans soldes) | fuite de données PaySim discutée honnêtement |

Bonus si le temps le permet : Airflow (DAG nocturne, profil `orchestration`), Grafana (profil `viz`),
Data Docs Great Expectations, `governance.erase_customer --dry-run` (droit à l'effacement).

## Plan B
- La couche speed ne démarre pas (mémoire) : l'écran Payer affiche « en attente » ; montrer le **Simulateur**
  et l'historique batch (`score_source = batch`), puis expliquer la réconciliation `MERGE`.
- Pas de réseau pour le téléphone : utiliser la vue mobile du navigateur (même PWA).
- Captures d'écran de secours dans `docs/captures/` (à prendre la veille).
