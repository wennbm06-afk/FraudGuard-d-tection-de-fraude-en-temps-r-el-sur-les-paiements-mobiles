"""Paiements : publication d'une transaction dans le topic Kafka `transactions`.

Utilisé par l'application client (paiement réel) et par le simulateur de l'équipe risque.
Le message suit exactement le schéma du producteur PaySim (`common.schemas.TRANSACTION_SCHEMA`),
si bien que la couche speed le traite comme n'importe quelle transaction du flux.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from confluent_kafka import Producer
from fastapi import HTTPException
from pydantic import BaseModel, Field

from fraudguard.common.config import Settings, get_pii_salt
from fraudguard.common.reference import CHANNELS, REGIONS
from fraudguard.common.schemas import TRANSACTION_SCHEMA

STATUS_LABEL = {"APPROVE": "Acceptée", "REVIEW": "En vérification", "BLOCK": "Bloquée"}


class PaymentIn(BaseModel):
    """Paiement saisi dans l'application (ou injecté par le simulateur)."""

    type: Literal["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]
    amount: float = Field(gt=0, le=1e8)
    name_dest: str = Field(min_length=2, max_length=20, pattern=r"^[CM]\d+$")
    channel: str = "app"
    location: str = REGIONS[0]
    old_balance_orig: float | None = Field(default=None, ge=0)
    note: str | None = Field(default=None, max_length=120)


def account_key(account_id: str) -> str:
    """Clé pseudonymisée d'un compte (même calcul SHA-256 salé que Silver : common.pii)."""
    return hashlib.sha256((get_pii_salt() + account_id).encode("utf-8")).hexdigest()


def status_label(row: dict[str, Any]) -> dict[str, Any]:
    """Ajoute le libellé de statut destiné au client (sans score ni règle)."""
    row["status_label"] = STATUS_LABEL.get(row.get("decision") or "", "En cours d'analyse")
    return row


def record_request(conn: Any, account_id: str, body: PaymentIn, result: dict[str, Any]) -> None:
    """Trace le paiement envoyé (affiché « En cours d'analyse » jusqu'à la décision speed)."""
    conn.execute(
        """INSERT INTO payment_requests
           (transaction_id, account_key, type, amount, channel, location, submitted_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (transaction_id) DO NOTHING""",
        (
            result["transaction_id"],
            account_key(account_id),
            body.type,
            body.amount,
            body.channel,
            body.location,
            result["submitted_at"],
        ),
    )


def publish_payment(
    producer: Producer, settings: Settings, account_id: str, body: PaymentIn
) -> dict[str, Any]:
    """Construit le message au format du topic `transactions` et le publie."""
    if body.channel not in CHANNELS or body.location not in REGIONS:
        raise HTTPException(422, "Canal ou région inconnu")
    now = datetime.now(UTC)
    old = body.old_balance_orig if body.old_balance_orig is not None else body.amount
    deposit = body.type == "CASH_IN"  # un dépôt crédite le compte du client (comme dans PaySim)
    msg = {
        "transaction_id": str(uuid.uuid4()),
        "event_ts": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "step": None,
        "type": body.type,
        "amount": body.amount,
        "name_orig": f"APP-{account_id}",
        "account_id": account_id,
        "old_balance_orig": old,
        "new_balance_orig": old + body.amount if deposit else max(old - body.amount, 0.0),
        "name_dest": body.name_dest,
        "old_balance_dest": 0.0,
        "new_balance_dest": 0.0 if deposit else body.amount,
        "is_fraud": 0,  # étiquette inconnue au moment du paiement
        "is_flagged_fraud": int(body.type == "TRANSFER" and body.amount > 200_000),
        "channel": body.channel,
        "location": body.location,
    }
    msg = {f: msg[f] for f in TRANSACTION_SCHEMA.fieldNames()}
    producer.produce(settings.topic_transactions, key=account_id, value=json.dumps(msg))
    producer.flush(5)
    return {"transaction_id": msg["transaction_id"], "submitted_at": msg["event_ts"]}
