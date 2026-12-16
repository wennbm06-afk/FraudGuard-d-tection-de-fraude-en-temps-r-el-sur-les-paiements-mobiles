"""Producteur Kafka : rejoue les transactions PaySim postérieures à la coupure, en temps réel.

Chaque ligne est enrichie (transaction_id, event_ts réel, account_id, canal, localisation),
sérialisée en JSON et publiée sur le topic `transactions` (clé = account_id, acks=all).

    python -m fraudguard.ingestion.producer --rate 500 --duration 60
    python -m fraudguard.ingestion.producer --rate 200 --inject-anomalies 0.02 --loop
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import Counter, Gauge, start_http_server

from fraudguard.common import ids
from fraudguard.common.config import Settings, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.reference import CHANNEL_WEIGHTS, CHANNELS, REGION_WEIGHTS, REGIONS
from fraudguard.common.schemas import PAYSIM_TO_MESSAGE, TRANSACTION_SCHEMA

logger = logging.getLogger(__name__)

TOPIC_PARTITIONS = 3

MESSAGES_SENT = Counter(
    "fraudguard_producer_messages_total", "Messages acquittés par Kafka", ["topic"]
)
SEND_ERRORS = Counter("fraudguard_producer_errors_total", "Erreurs de livraison", ["topic"])
ANOMALIES = Counter(
    "fraudguard_producer_anomalies_total", "Anomalies injectées volontairement", ["kind"]
)
TARGET_RATE = Gauge("fraudguard_producer_target_rate", "Débit cible (messages/s)")
ACTUAL_RATE = Gauge("fraudguard_producer_actual_rate", "Débit mesuré sur la dernière fenêtre")

ANOMALY_KINDS = ["duplicate", "negative_amount", "unknown_type", "missing_id", "bad_timestamp"]


# --------------------------------------------------------------------------- topic
def ensure_topic(bootstrap: str, topic: str, partitions: int = TOPIC_PARTITIONS) -> None:
    """Crée le topic s'il n'existe pas (idempotent)."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        logger.info("Topic %s déjà présent", topic)
        return
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=partitions, replication_factor=1)]
    )
    try:
        futures[topic].result(timeout=30)
        logger.info("Topic %s créé (%d partitions)", topic, partitions)
    except KafkaException as exc:  # course possible avec un autre producteur
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


# ------------------------------------------------------------------------ données
def iter_paysim(csv_path: Path, from_step: int, chunksize: int = 100_000) -> Iterator[dict]:
    """Lignes PaySim (dictionnaires) dont le step est >= from_step, dans l'ordre du fichier."""
    for chunk in pd.read_csv(csv_path, chunksize=chunksize):
        chunk = chunk[chunk["step"] >= from_step]
        if not chunk.empty:
            yield from chunk.to_dict("records")


def build_message(
    row: dict[str, Any], n_accounts: int, rng: random.Random, now: datetime
) -> dict[str, Any]:
    """Message enrichi à partir d'une ligne PaySim (fonction pure, testable)."""
    msg: dict[str, Any] = {
        "transaction_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_ts": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    for src, dst in PAYSIM_TO_MESSAGE.items():
        value = row[src]
        msg[dst] = value.item() if hasattr(value, "item") else value  # numpy -> Python
    msg["account_id"] = ids.paysim_account_id(str(row["nameOrig"]), n_accounts)
    msg["channel"] = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0]
    msg["location"] = rng.choices(REGIONS, weights=REGION_WEIGHTS)[0]
    return {field: msg[field] for field in TRANSACTION_SCHEMA.fieldNames()}  # ordre du schéma


def corrupt(msg: dict[str, Any], kind: str) -> dict[str, Any]:
    """Applique une anomalie de qualité (sauf duplicate, géré à l'envoi)."""
    bad = dict(msg)
    if kind == "negative_amount":
        bad["amount"] = -abs(float(bad["amount"]) or 1.0)
    elif kind == "unknown_type":
        bad["type"] = "UNKNOWN"
    elif kind == "missing_id":
        bad["transaction_id"] = None
    elif kind == "bad_timestamp":
        bad["event_ts"] = "not-a-timestamp"
    return bad


def count_accounts(settings: Settings) -> int:
    """Nombre de comptes de la base bank (pour la correspondance déterministe)."""
    import psycopg

    with psycopg.connect(settings.pg_bank_dsn) as conn:
        return conn.execute("SELECT count(*) FROM accounts").fetchone()[0]


# --------------------------------------------------------------------------- envoi
class RateLimiter:
    """Cadence régulière : le i-ème message part au plus tôt à start + i / rate."""

    def __init__(self, rate: float) -> None:
        self.interval = 1.0 / rate
        self.start = time.perf_counter()
        self.sent = 0

    def wait(self) -> None:
        """Attend jusqu'au créneau du prochain message."""
        target = self.start + self.sent * self.interval
        delay = target - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        self.sent += 1


def run(args: argparse.Namespace, settings: Settings) -> dict[str, float]:
    """Boucle de production ; renvoie les statistiques finales."""
    topic = settings.topic_transactions
    ensure_topic(settings.kafka_bootstrap, topic)
    n_accounts = args.n_accounts or count_accounts(settings)
    logger.info("Correspondance PaySim sur %d comptes", n_accounts)

    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "lz4",
            "client.id": "fraudguard-producer",
        }
    )
    delivered = {"ok": 0, "err": 0}
    # Séries initialisées à 0 : visibles dans Prometheus dès le démarrage
    MESSAGES_SENT.labels(topic)
    SEND_ERRORS.labels(topic)
    for kind in ANOMALY_KINDS:
        ANOMALIES.labels(kind)

    def on_delivery(err: KafkaError | None, _msg: Any) -> None:
        if err is None:
            delivered["ok"] += 1
            MESSAGES_SENT.labels(topic).inc()
        else:
            delivered["err"] += 1
            SEND_ERRORS.labels(topic).inc()
            logger.error("Échec de livraison : %s", err)

    def send(msg: dict[str, Any]) -> None:
        key = msg.get("account_id") or ""
        while True:
            try:
                producer.produce(
                    topic, key=key, value=json.dumps(msg).encode(), on_delivery=on_delivery
                )
                break
            except BufferError:  # file locale pleine : on laisse partir les messages
                producer.poll(0.05)
        producer.poll(0)

    rng = random.Random(args.seed)
    limiter = RateLimiter(args.rate)
    TARGET_RATE.set(args.rate)
    t0 = time.perf_counter()
    window_start, window_count, total = t0, 0, 0
    csv_path = Path(args.csv)
    stop = False
    while not stop:
        for row in iter_paysim(csv_path, args.from_step):
            msg = build_message(row, n_accounts, rng, datetime.now(UTC))
            if args.inject_anomalies and rng.random() < args.inject_anomalies:
                kind = rng.choice(ANOMALY_KINDS)
                ANOMALIES.labels(kind).inc()
                if kind == "duplicate":
                    limiter.wait()
                    send(msg)  # même transaction_id envoyé deux fois
                    total += 1
                else:
                    msg = corrupt(msg, kind)
            limiter.wait()
            send(msg)
            total += 1
            window_count += 1

            now = time.perf_counter()
            if now - window_start >= 10:
                rate = window_count / (now - window_start)
                ACTUAL_RATE.set(rate)
                logger.info("%d messages envoyés, débit %.0f msg/s", total, rate)
                window_start, window_count = now, 0
            if (args.duration and now - t0 >= args.duration) or (
                args.max_messages and total >= args.max_messages
            ):
                stop = True
                break
        else:
            if not args.loop:
                stop = True
            else:
                logger.info("Fin du fichier : reprise au début (--loop)")

    producer.flush(30)
    elapsed = time.perf_counter() - t0
    stats = {
        "sent": total,
        "delivered": delivered["ok"],
        "errors": delivered["err"],
        "elapsed_s": round(elapsed, 2),
        "rate": round(delivered["ok"] / elapsed, 1) if elapsed else 0.0,
    }
    logger.info("Terminé : %s", stats)
    return stats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Arguments de la ligne de commande."""
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Producteur Kafka FraudGuard")
    parser.add_argument("--rate", type=float, default=200.0, help="messages/s (100 à 1000)")
    parser.add_argument("--duration", type=float, default=0, help="arrêt après N s (0 = aucun)")
    parser.add_argument("--max-messages", type=int, default=0, help="arrêt après N messages")
    parser.add_argument("--csv", default=settings.paysim_csv, help="CSV PaySim à rejouer")
    parser.add_argument(
        "--from-step",
        type=int,
        default=settings.paysim_stream_from_step,
        help="premier step rejoué (coupure batch/temps réel)",
    )
    parser.add_argument(
        "--inject-anomalies",
        type=float,
        default=0.0,
        help="proportion de messages altérés (doublons, champs invalides), ex. 0.01",
    )
    parser.add_argument("--loop", action="store_true", help="reprend au début en fin de fichier")
    parser.add_argument("--n-accounts", type=int, default=0, help="évite la requête à la base bank")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--metrics-port", type=int, default=settings.producer_metrics_port)
    args = parser.parse_args(argv)
    if not 1 <= args.rate <= 5000:
        parser.error("--rate doit être compris entre 1 et 5000")
    return args


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    args = parse_args(argv)
    settings = get_settings()
    if not Path(args.csv).exists():
        raise SystemExit(f"CSV introuvable : {args.csv} (voir README, section PaySim)")
    if args.metrics_port:
        start_http_server(args.metrics_port)
        logger.info("Métriques Prometheus sur http://127.0.0.1:%d/metrics", args.metrics_port)
    run(args, settings)


if __name__ == "__main__":
    main()
