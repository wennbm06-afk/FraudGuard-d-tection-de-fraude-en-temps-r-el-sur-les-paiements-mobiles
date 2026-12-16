"""Référentiels partagés (régions, canaux, types PaySim) : source unique pour tous les modules."""

from __future__ import annotations

# Les 12 régions administratives du Maroc (cadre loi 09-08 / CNDP).
REGIONS: list[str] = [
    "Tanger-Tétouan-Al Hoceïma",
    "L'Oriental",
    "Fès-Meknès",
    "Rabat-Salé-Kénitra",
    "Béni Mellal-Khénifra",
    "Casablanca-Settat",
    "Marrakech-Safi",
    "Drâa-Tafilalet",
    "Souss-Massa",
    "Guelmim-Oued Noun",
    "Laâyoune-Sakia El Hamra",
    "Dakhla-Oued Ed-Dahab",
]
# Poids approximatifs (population) : Casablanca-Settat et Rabat-Salé-Kénitra dominent.
REGION_WEIGHTS: list[float] = [10, 7, 12, 14, 7, 20, 13, 5, 8, 1.5, 1.5, 1]

# Canaux de paiement mobile simulés et leur fréquence.
CHANNELS: list[str] = ["app", "ussd", "web", "agent"]
CHANNEL_WEIGHTS: list[float] = [60, 20, 10, 10]

# Types de transaction PaySim (les fraudes n'existent que sur TRANSFER et CASH_OUT).
PAYSIM_TYPES: list[str] = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
FRAUD_TYPES: list[str] = ["TRANSFER", "CASH_OUT"]

# PaySim : 1 step = 1 heure, 744 steps (31 jours).
PAYSIM_STEPS = 744
