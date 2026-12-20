"""Démonstration : 100 paiements en direct, dont la vraie étiquette est connue.

Transactions PaySim de la période jamais vue par le modèle (step >= PAYSIM_STREAM_FROM_STEP),
moitié fraudes, moitié normales, envoyées dans Kafka comme de vrais paiements. La couche speed
décide ; le script compare chaque décision à l'étiquette et mesure le délai.
La proportion de fraudes (50 %) est volontairement très supérieure à la réalité (0,13 %) : la
précision affichée ne vaut donc que pour cette démonstration.

    python scripts/demo_100.py              # prérequis : up-demo, mlflow-local, api, speed
    python scripts/demo_100.py --dry-run    # affiche la sélection sans rien envoyer
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import UTC, datetime

import pandas as pd
import psycopg
from confluent_kafka import Producer

from fraudguard.common.bank import count_accounts
from fraudguard.common.config import Settings, get_settings
from fraudguard.ingestion.producer import build_message

MAX_LATENCY_S = 5.0
WAIT_S = 180.0


def say(text: str) -> None:
    """Affiche une ligne tout de suite."""
    sys.stdout.write(text + "\n")
    sys.stdout.flush()


def select_rows(settings: Settings, count: int, seed: int) -> list[dict]:
    """Moitié fraudes, moitié normales, tirées au hasard (graine fixe) après la coupure."""
    chunks = pd.read_csv(settings.paysim_csv, chunksize=200_000)
    recent = pd.concat(c[c["step"] >= settings.paysim_stream_from_step] for c in chunks)
    half = count // 2
    frauds = recent[recent["isFraud"] == 1].sample(half, random_state=seed)
    legit = recent[recent["isFraud"] == 0].sample(count - half, random_state=seed)
    return pd.concat([frauds, legit]).sample(frac=1, random_state=seed).to_dict("records")


def wait_decisions(settings: Settings, ids: list[str]) -> dict[str, tuple[str, float]]:
    """Attend les décisions dans live_scores : {transaction_id: (décision, latence)}."""
    deadline = time.monotonic() + WAIT_S
    found: dict[str, tuple[str, float]] = {}
    with psycopg.connect(settings.pg_dsn(settings.pg_analytics_db), autocommit=True) as conn:
        while len(found) < len(ids) and time.monotonic() < deadline:
            rows = conn.execute(
                """SELECT transaction_id, decision, extract(epoch FROM scored_ts - event_ts)
                   FROM live_scores WHERE transaction_id = ANY(%s)""",
                (ids,),
            ).fetchall()
            found = {r[0]: (r[1], float(r[2])) for r in rows}
            time.sleep(0.5)
    return found


def main() -> int:
    """Envoie les paiements, affiche le bilan ; code 1 si des décisions manquent ou tardent."""
    parser = argparse.ArgumentParser(description="100 paiements en direct")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--rate", type=float, default=2.0, help="paiements par seconde")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    settings = get_settings()
    rows = select_rows(settings, args.count, args.seed)
    say(f"{len(rows)} paiements : {sum(r['isFraud'] for r in rows)} fraudes, types et montants :")
    say(
        pd.DataFrame(rows)
        .groupby(["isFraud", "type"])["amount"]
        .describe()[["count", "50%"]]
        .to_string()
    )
    if args.dry_run:
        return 0

    n_accounts = count_accounts(settings)
    rng = random.Random()  # identifiants nouveaux à chaque démonstration
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    truth: dict[str, dict] = {}
    for row in rows:
        msg = build_message(row, n_accounts, rng, datetime.now(UTC))
        truth[msg["transaction_id"]] = row
        producer.produce(settings.topic_transactions, key=msg["account_id"], value=json.dumps(msg))
        producer.poll(0)
        time.sleep(1 / args.rate)
    if producer.flush(10):
        say("KO  Kafka n'a pas acquitté tous les paiements")
        return 1

    found = wait_decisions(settings, list(truth))
    table = {(f, d): 0 for f in (1, 0) for d in ("APPROVE", "REVIEW", "BLOCK")}
    for tx, (decision, _) in found.items():
        table[(truth[tx]["isFraud"], decision)] += 1
    say(f"\n{'':<12}{'Acceptées':>11}{'À vérifier':>12}{'Bloquées':>10}")
    for label, name in ((1, "Fraudes"), (0, "Normales")):
        a, r, b = (table[(label, d)] for d in ("APPROVE", "REVIEW", "BLOCK"))
        say(f"{name:<12}{a:>11}{r:>12}{b:>10}")
    n_frauds = sum(r["isFraud"] for r in rows)
    stopped = table[(1, "REVIEW")] + table[(1, "BLOCK")]
    say(f"\nFraudes arrêtées (vérifiées ou bloquées) : {stopped} sur {n_frauds}")
    latencies = sorted(lat for _, lat in found.values())
    if latencies:
        p95 = latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))]
        late = sum(lat > MAX_LATENCY_S for lat in latencies)
        say(
            f"Délai : médian {latencies[len(latencies) // 2]:.2f} s, p95 {p95:.2f} s, "
            f"{late} au-delà de 5 s"
        )
    missing = len(truth) - len(found)
    say(f"Décisions reçues : {len(found)} sur {len(truth)}")
    return int(missing > 0 or not latencies or latencies[-1] > MAX_LATENCY_S)


if __name__ == "__main__":
    sys.exit(main())
