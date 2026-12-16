"""Échantillon SYNTHÉTIQUE au format PaySim, pour les tests et les démonstrations sans le vrai CSV.

Ce n'est pas PaySim : les distributions sont grossières. Il ne doit servir ni à l'entraînement
ni à l'évaluation des modèles, seulement au test de la chaîne (producteur, Bronze, Silver).

    python -m fraudguard.ingestion.paysim_sample --rows 200000 --out data/raw/paysim_sample.csv
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
from pathlib import Path

from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.reference import FRAUD_TYPES, PAYSIM_STEPS, PAYSIM_TYPES

logger = logging.getLogger(__name__)

HEADER = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]
TYPE_WEIGHTS = [22, 35, 1, 34, 8]  # proportions approximatives de PaySim
FRAUD_RATE_ON_FRAUD_TYPES = 0.003  # environ 0,13 % au global


def generate_rows(n: int, seed: int = 42) -> list[list]:
    """Lignes PaySim synthétiques triées par step (comme le fichier d'origine)."""
    rng = random.Random(seed)
    rows = []
    for _ in range(n):
        step = rng.randint(1, PAYSIM_STEPS - 1)
        tx_type = rng.choices(PAYSIM_TYPES, weights=TYPE_WEIGHTS)[0]
        fraud = tx_type in FRAUD_TYPES and rng.random() < FRAUD_RATE_ON_FRAUD_TYPES
        old_orig = round(rng.uniform(0, 200_000), 2)
        amount = old_orig if fraud else round(rng.lognormvariate(10, 1.2), 2)
        new_orig = (
            round(max(old_orig - amount, 0.0), 2) if tx_type != "CASH_IN" else old_orig + amount
        )
        dest_prefix = "M" if tx_type == "PAYMENT" else "C"
        old_dest = 0.0 if dest_prefix == "M" else round(rng.uniform(0, 500_000), 2)
        new_dest = 0.0 if dest_prefix == "M" else round(old_dest + amount, 2)
        rows.append(
            [
                step,
                tx_type,
                amount,
                f"C{rng.randint(10**8, 10**10)}",
                old_orig,
                new_orig,
                f"{dest_prefix}{rng.randint(10**8, 10**10)}",
                old_dest,
                new_dest,
                int(fraud),
                int(fraud and tx_type == "TRANSFER" and amount > 200_000),
            ]
        )
    rows.sort(key=lambda r: r[0])
    return rows


def write_csv(path: Path, rows: list[list]) -> None:
    """Écrit l'échantillon avec l'en-tête PaySim d'origine."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(HEADER)
        writer.writerows(rows)
    logger.info("Échantillon synthétique PaySim : %d lignes -> %s", len(rows), path)


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Échantillon PaySim synthétique (tests)")
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path("data/raw/paysim_sample.csv"))
    args = parser.parse_args(argv)
    write_csv(args.out, generate_rows(args.rows, args.seed))


if __name__ == "__main__":
    main()
