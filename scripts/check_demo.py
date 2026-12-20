"""Vérifie la démonstration : trois paiements réels, décision attendue et délai de chacun.

Passe par l'API comme l'application client (Kafka -> couche speed -> décision).
Prérequis : up-demo, mlflow-local, api et speed lancés. Code de sortie 1 si un contrôle échoue.

    python scripts/check_demo.py
"""

from __future__ import annotations

import os
import random
import sys
import time
from datetime import datetime
from pathlib import Path

import httpx
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
URL = os.getenv("FRAUDGUARD_URL", "http://127.0.0.1:8070")
MAX_LATENCY_S = 5.0
WAIT_S = 90.0


def pay(
    api: httpx.Client, kind: str, amount: float, dest: str, wait: float = WAIT_S
) -> tuple[str, float]:
    """Envoie un paiement et attend sa décision ; renvoie (décision, latence en secondes)."""
    body = {"type": kind, "amount": amount, "name_dest": dest}
    sent = api.post("/api/me/payments", json=body).raise_for_status().json()
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        answer = api.get(f"/api/me/payments/{sent['transaction_id']}")
        if answer.status_code == 200:
            row = answer.json()
            start, end = (datetime.fromisoformat(row[c]) for c in ("event_ts", "scored_ts"))
            return row["decision"], (end - start).total_seconds()
        if answer.status_code != 404:
            answer.raise_for_status()
        time.sleep(0.3)
    return "AUCUNE (délai dépassé)", wait


def main() -> int:
    """Déroule les trois paiements ; renvoie le nombre d'échecs."""
    with httpx.Client(base_url=URL, timeout=15) as api:
        login = api.post(
            "/api/auth/login",
            json={
                "username": os.getenv("APP_CLIENT_USER", "client"),
                "password": os.environ["APP_CLIENT_PASSWORD"],
            },
        )
        api.headers["Authorization"] = f"Bearer {login.raise_for_status().json()['token']}"
        limit = float(api.get("/api/me/account").raise_for_status().json()["daily_limit"])
        new_dest = f"C{random.randrange(10**9, 10**10)}"  # jamais vu : nouveau bénéficiaire
        suspicious = round(limit * 0.9, 2)
        cases = [
            ("Paiement normal", "PAYMENT", 150.0, "M1200345", {"APPROVE"}),
            ("Virement suspect", "TRANSFER", suspicious, new_dest, {"REVIEW", "BLOCK"}),
            ("Au-dessus du plafond", "TRANSFER", max(limit * 2, 500_000), "C7654321", {"BLOCK"}),
        ]
        sys.stdout.write("Échauffement (premier micro-batch, non mesuré)...\n")
        sys.stdout.flush()
        # Spark peut mettre quelques minutes à démarrer sur un PC de 8 Go
        decision, _ = pay(api, "PAYMENT", 20.0, "M1200345", wait=300)
        if decision.startswith("AUCUNE"):
            sys.stdout.write("KO  Le scoring temps réel ne répond pas (voir la fenêtre `speed`)\n")
            return 1
        failures = 0
        for title, kind, amount, dest, expected in cases:
            decision, latency = pay(api, kind, amount, dest)
            ok = decision in expected and latency <= MAX_LATENCY_S
            failures += not ok
            sys.stdout.write(
                f"{'OK' if ok else 'KO'}  {title} ({kind} {amount:.2f}) : {decision}, "
                f"{latency:.2f} s "
                f"(attendu {'/'.join(sorted(expected))}, <= {MAX_LATENCY_S:.0f} s)\n"
            )
    return failures


if __name__ == "__main__":
    sys.exit(1 if main() else 0)
