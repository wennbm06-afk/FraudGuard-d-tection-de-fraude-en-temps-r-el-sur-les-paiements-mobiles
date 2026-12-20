# Plan de la présentation (soutenance, ~20 min + démonstration)

| # | Diapositive | Contenu | Support |
|---|---|---|---|
| 1 | Titre | FraudGuard : détection de fraude en temps réel sur les paiements mobiles ; équipe, encadrant, date | logo |
| 2 | Problématique | essor du mobile money, fraude par prise de contrôle de compte et vidage ; besoin de décider en < 5 s tout en gardant un historique fiable | chiffres clés |
| 3 | Objectifs | score par transaction < 5 s, alertes, cube analytique, tableau de bord, conformité RGPD | 4 icônes |
| 4 | Données | PaySim (6,3 M transactions, 744 h, 0,13 % de fraudes), clients Faker, CDC de la base bancaire | tableau |
| 5 | Concepts | architecture Lambda (batch + speed + serving), médaillon Bronze/Silver/Gold, CDC, exactly-once | schéma |
| 6 | Architecture | schéma Mermaid de [architecture.md](architecture.md) | schéma |
| 7 | Pourquoi Lambda et pas Kappa | le batch recalcule tout l'historique et fait foi, le speed est provisoire ; réconciliation `MERGE` | comparatif |
| 8 | Ingestion et qualité | Kafka KRaft, Debezium, Bronze brut, Silver nettoyée + Great Expectations + pseudonymisation | capture Data Docs |
| 9 | Une seule logique | `common/` appelé par batch et streaming ; test d'égalité des features | extrait de code |
| 10 | Cube et features | cube OLAP Spark SQL, features de vélocité, nouveau bénéficiaire, vidage | requêtes + EXPLAIN |
| 11 | Machine learning | LR vs GBT, déséquilibre (pondération), AUC-PR, **avec / sans soldes** (fuite de données), alias `champion` | courbes PR |
| 12 | Moteur de décision | score + 9 règles métier paramétrables + listes noire/blanche → APPROVE / REVIEW / BLOCK ; explicabilité | tableau des règles |
| 13 | Temps réel | Structured Streaming, latence mesurée, alertes Kafka, SSE | graphe Grafana |
| 14 | Application | espaces admin, analyste (dossiers, historique, comptes à risque), client mobile (PWA) | captures |
| 15 | Orchestration et supervision | DAG nocturne Airflow, Prometheus/Grafana, écran Supervision | captures |
| 16 | Gouvernance et RGPD | registre de traitement, pseudonymisation, droit à l'effacement, politiques MinIO, audit, 2FA, OpenMetadata | schéma |
| 17 | Démonstration | [scenario_demo.md](scenario_demo.md) (5 min) | live |
| 18 | Résultats | métriques du modèle, latence, volumes, taux de fraudes interceptées | tableau |
| 19 | Limites | [limites.md](limites.md) : scores speed provisoires, fuite PaySim, données simulées, mono-nœud | liste |
| 20 | Perspectives | application native + push, SHAP, dérive des données, déploiement distribué, OIDC/HTTPS | liste |
| 21 | Conclusion et questions | | |

Conseils : une idée par diapositive, captures réelles de l'application, chiffres issus de `docs/ml_results.md`
et de l'écran Rapport d'activité, démonstration répétée la veille avec la vidéo de secours prête.
