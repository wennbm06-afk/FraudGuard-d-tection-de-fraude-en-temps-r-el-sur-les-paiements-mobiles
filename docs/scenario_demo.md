# Démonstration (5 minutes)

Un seul objectif : montrer qu'une fraude est détectée **au moment du paiement**, et que les règles métier sont
respectées. Rien n'est recalculé devant le jury ; seuls les services nécessaires tournent (PC de 8 Go de RAM).

## Préparation (au moins une heure avant)
Fermer les applications inutiles, puis :
```powershell
.\tasks.ps1 demo         # démarre tout : Kafka, PostgreSQL, MinIO, modèle, application, scoring
.\tasks.ps1 demo-check   # vérifie que tout marche
.\tasks.ps1 demo-stop    # après la soutenance : arrête tout, les données sont conservées
```
Application : http://localhost:8070.
Le script envoie les trois paiements ci-dessous et contrôle la décision et le délai de chacun.
À lancer au moins une heure avant la soutenance : au-delà de 5 paiements en une heure, la règle de vélocité (R04) met
aussi les petits paiements en vérification.

## Déroulé
Deux onglets : le **client** qui paie et l'**analyste** qui surveille.

| Étape | Action (client) | Décision attendue | Message clé |
|---|---|---|---|
| 1 | Payer 150 MAD à un marchand | **Acceptée** | un paiement normal n'est pas gêné |
| 2 | Virement important vers un nouveau bénéficiaire, sous le plafond | **En vérification** ou **Bloquée** | nouveau bénéficiaire, compte vidé : règle R06 (compte vidé) et score du modèle |
| 3 | Virement au-dessus du plafond journalier | **Bloquée** | règle bloquante R01, quel que soit le score |
| 4 | `.\tasks.ps1 demo-100` : 100 paiements, 50 fraudes et 50 normaux | tableau fraudes / décisions | vraies transactions PaySim, jamais vues par le modèle |
| 5 | Analyste : ouvrir le dossier de l'étape 3 | score, règles et « Pourquoi ce score ? » | décision explicable, revue humaine |

## À dire au jury
- Ingestion, nettoyage et qualité portent sur PaySim complet (6,3 M de lignes) ; Gold et le modèle sur 20 % des
  comptes avec tout leur historique (`GOLD_ACCOUNT_SHARE=0.2` dans `.env`), faute de mémoire.
- Le client ne voit ni son score ni les règles : cela aiderait un fraudeur à les contourner.

- Les 100 paiements contiennent 50 % de fraudes pour la démonstration ; en réalité, c'est environ 0,13 %.

## Secours
Enregistrer la veille une vidéo de ces étapes. Si le scoring en direct ne démarre pas, l'API seule suffit pour
montrer l'historique, les dossiers et les scores déjà calculés.
