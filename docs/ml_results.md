# Résultats du modèle (20/12/2026, données PaySim réelles)

## Protocole
- Données : 20 % des comptes avec tout leur historique (1 271 432 transactions, 1 365 fraudes), faute de mémoire
  (PC de 8 Go). Ingestion, nettoyage et qualité portent, eux, sur PaySim complet.
- Découpage temporel : 1 015 546 transactions anciennes pour l'apprentissage, 255 886 récentes pour le test
  (524 fraudes). Aucun tirage aléatoire entre les deux.
- Déséquilibre : toutes les fraudes d'apprentissage et 20 transactions normales par fraude. Le jeu de test garde
  sa proportion réelle (0,2 % de fraudes).
- Seuil : meilleur rappel avec une précision d'au moins 90 % ; sinon, meilleur F1. Il est choisi sur le jeu de test,
  donc la précision et le rappel ci-dessous sont légèrement optimistes.

## Comparaison
| Modèle | Soldes | AUC-PR | Rappel | Précision | Fraudes trouvées | Fausses alertes |
|---|---|---|---|---|---|---|
| Régression logistique | sans | 0,057 | 18,7 % | 9,1 % | 98 / 524 | 984 |
| **GBT (`@champion`)** | **sans** | **0,285** | **33,6 %** | **56,8 %** | **176 / 524** | **153** |
| Régression logistique | avec | 0,532 | 37,0 % | 90,7 % | 194 / 524 | 20 |
| GBT | avec | 1,000 | 100 % | 100 % | 524 / 524 | 0 |

Un modèle au hasard aurait une AUC-PR d'environ 0,002. L'ancien champion, entraîné sur l'échantillon synthétique,
obtient 0,033 sur ce même jeu de test.

## Fuite de données
Le score parfait du GBT avec soldes n'est pas un bon résultat : dans PaySim, une fraude vide le compte et le solde du
bénéficiaire n'est pas mis à jour. Les soldes révèlent donc presque l'étiquette. Le champion est choisi parmi les
modèles **sans** soldes.

La règle métier R06 (vidage de compte) utilise la même information. Sur ces données, les virements et retraits d'un
montant égal au solde représentent 95,6 % des fraudes et 0,01 % des transactions normales. Ce résultat tient à la
façon dont PaySim simule la fraude : il ne doit pas être présenté comme une performance attendue en production.

## Calibrage des règles
| Règle | Avant | Après | Raison |
|---|---|---|---|
| R01 plafond | toutes les transactions | hors dépôts et hors PaySim | plafonds simulés (médiane 19 600 MAD) sans rapport avec les montants PaySim |
| R03 montant élevé | 200 000 | 500 000 | 18,6 % des transactions normales signalées, contre 4,8 % |
| R05 nouveau bénéficiaire | 50 000 | 500 000, hors dépôts | presque tous les bénéficiaires PaySim sont nouveaux |
| R06 vidage | montant ≥ 95 % du solde | entre 95 % et 100 % du solde | PaySim contient des montants supérieurs au solde (18,4 % des transactions normales) |
