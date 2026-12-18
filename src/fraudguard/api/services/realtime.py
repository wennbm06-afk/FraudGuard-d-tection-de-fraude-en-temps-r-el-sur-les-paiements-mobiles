"""Consommateur Kafka des scores temps réel : persistance dans `analytics` et diffusion SSE.

Un thread lit `fraud_scores_live` (groupe `fraudguard-api`) :
- chaque score est inséré dans `live_scores` (historique et verdict de l'écran de paiement) ;
- une décision REVIEW ou BLOCK crée une alerte, ouvre un dossier d'enquête (`cases`, priorité
  haute si BLOCK) et est poussée aux clients connectés au flux SSE ;
- le titulaire du compte est notifié (application + push) ; pour REVIEW et BLOCK, on lui demande
  « Est-ce bien vous ? ».
Insertions idempotentes (ON CONFLICT DO NOTHING) : une relecture du topic ne crée aucun doublon.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError

from fraudguard.api.services.cases import open_case_for_decision
from fraudguard.api.services.notifications import (
    CONFIRM_DECISIONS,
    DECISION_MESSAGES,
    client_for_key,
    notify,
)
from fraudguard.common.config import Settings

logger = logging.getLogger(__name__)

SCORE_KEYS = [
    "transaction_id",
    "account_key",
    "dest_key",
    "event_ts",
    "type",
    "amount",
    "channel",
    "location",
    "score",
    "prediction",
    "decision",
    "decision_reason",
    "rule_hits",
    "top_factors",
    "model_version",
    "scored_ts",
]
_COLS = ", ".join(SCORE_KEYS)
_VALUES = ", ".join(f"%({k})s" for k in SCORE_KEYS)
INSERT_SCORE = f"INSERT INTO live_scores ({_COLS}) VALUES ({_VALUES}) ON CONFLICT DO NOTHING"
INSERT_ALERT = f"INSERT INTO alerts ({_COLS}) VALUES ({_VALUES}) ON CONFLICT DO NOTHING"


def to_row(message: dict[str, Any]) -> dict[str, Any]:
    """Message Kafka -> ligne SQL (rule_hits : liste -> texte séparé par des virgules)."""
    row = {k: message.get(k) for k in SCORE_KEYS}
    for key in ("rule_hits", "top_factors"):
        if isinstance(row.get(key), list):
            row[key] = ",".join(row[key])
    return row


class AlertHub:
    """Diffusion des alertes vers les abonnés SSE (thread Kafka -> boucle asyncio)."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        """Associe la boucle asyncio du serveur."""
        self._loop = loop

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        """Nouvel abonné (une file par client)."""
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=500)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        """Retire un abonné déconnecté."""
        self._subscribers.discard(queue)

    def publish(self, event: dict[str, Any]) -> None:
        """Appelé depuis le thread Kafka : dépôt thread-safe dans chaque file."""
        if self._loop is None:
            return
        for queue in list(self._subscribers):
            self._loop.call_soon_threadsafe(_offer, queue, event)

    @property
    def subscribers(self) -> int:
        """Nombre de clients connectés."""
        return len(self._subscribers)


def _offer(queue: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
    if not queue.full():
        queue.put_nowait(event)


class ScoreConsumer(threading.Thread):
    """Thread de consommation Kafka (arrêt propre via stop())."""

    def __init__(self, settings: Settings, hub: AlertHub) -> None:
        super().__init__(name="score-consumer", daemon=True)
        self.settings = settings
        self.hub = hub
        self._stop_event = threading.Event()
        self.consumed = 0

    def stop(self) -> None:
        """Demande l'arrêt."""
        self._stop_event.set()

    def handle(self, conn: psycopg.Connection, message: dict[str, Any]) -> None:
        """Persiste un score ; ouvre alerte et dossier si la décision n'est pas APPROVE."""
        row = to_row(message)
        with conn.transaction():
            conn.execute(INSERT_SCORE, row)
            owner = client_for_key(conn, row.get("account_key"))
            if owner and row.get("decision") in DECISION_MESSAGES:
                action = "CONFIRM" if row["decision"] in CONFIRM_DECISIONS else None
                notify(conn, owner, DECISION_MESSAGES[row["decision"]], row, action)
            if row.get("decision") in ("REVIEW", "BLOCK"):
                conn.execute(INSERT_ALERT, row)
                open_case_for_decision(conn, row)
        self.hub.publish({"kind": "score", **row})

    def run(self) -> None:  # noqa: D102
        consumer = Consumer(
            {
                "bootstrap.servers": self.settings.kafka_bootstrap,
                "group.id": "fraudguard-api",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        consumer.subscribe([self.settings.topic_scores])
        dsn = self.settings.pg_dsn(self.settings.pg_analytics_db)
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                while not self._stop_event.is_set():
                    msg = consumer.poll(1.0)
                    if msg is None:
                        continue
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.debug("Kafka : %s", msg.error())
                        continue
                    try:
                        self.handle(conn, json.loads(msg.value()))
                    except (ValueError, psycopg.Error) as exc:
                        logger.warning("Score ignoré (%s)", exc)
                        continue
                    self.consumed += 1
        except psycopg.Error as exc:
            logger.error("Consommateur des scores arrêté : %s", exc)
        finally:
            consumer.close()
