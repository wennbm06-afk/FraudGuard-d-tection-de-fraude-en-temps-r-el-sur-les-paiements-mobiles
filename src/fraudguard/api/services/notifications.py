"""Notifications des clients (application mobile).

Le lien client <-> transaction passe par la clé pseudonymisée du compte : la clé de chaque compte
client est recalculée (SHA-256 salé) et mise en cache quelques minutes.

Chaque notification est aussi envoyée en push sur les appareils abonnés (services/push.py).
Une notification portant `action = 'CONFIRM'` demande au titulaire « Est-ce bien vous ? »
(opération retenue ou bloquée) : sa réponse est versée au dossier d'enquête (services/cases.py).
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

import psycopg

from fraudguard.api.services import push
from fraudguard.common.config import get_pii_salt

_CACHE: dict[str, Any] = {"at": 0.0, "keys": {}}
CACHE_TTL_S = 120

DECISION_MESSAGES = {
    "APPROVE": (
        "success",
        "Opération acceptée",
        "Nous avons exécuté votre {type} de {amount} MAD.",
    ),
    "REVIEW": (
        "warning",
        "Opération en vérification",
        "Par sécurité, votre {type} de {amount} MAD est en cours de vérification par notre équipe. "
        "Est-ce bien vous ?",
    ),
    "BLOCK": (
        "danger",
        "Opération bloquée",
        "Nous avons bloqué votre {type} de {amount} MAD. Est-ce bien vous ? Votre réponse aide "
        "notre équipe à traiter l'opération.",
    ),
}
# Décisions pour lesquelles on demande au titulaire de confirmer qu'il est l'auteur
CONFIRM_DECISIONS = ("REVIEW", "BLOCK")
CLIENT_ANSWER_MESSAGES = {
    "YES": (
        "info",
        "Merci pour votre confirmation",
        "Votre réponse a été transmise à notre équipe, qui finalise la vérification de votre "
        "{type} de {amount} MAD.",
    ),
    "NO": (
        "danger",
        "Opération signalée",
        "Merci : nous avons transmis votre signalement ({type} de {amount} MAD) à notre équipe, "
        "qui s'en occupe en priorité. Votre conseiller va vous contacter pour sécuriser votre "
        "compte.",
    ),
}
CASE_MESSAGES = {
    "FALSE_POSITIVE": (
        "success",
        "Opération validée",
        "Après vérification, nous avons validé votre {type} de {amount} MAD. Merci de votre "
        "patience.",
    ),
    "CONFIRMED_FRAUD": (
        "danger",
        "Fraude confirmée sur votre compte",
        "Une opération frauduleuse ({type} de {amount} MAD) a été stoppée. Votre conseiller va "
        "vous contacter pour sécuriser votre compte.",
    ),
}
TYPE_FR = {
    "PAYMENT": "paiement",
    "TRANSFER": "virement",
    "CASH_OUT": "retrait",
    "CASH_IN": "dépôt",
    "DEBIT": "prélèvement",
}


def client_for_key(conn: psycopg.Connection, account_key: str | None) -> str | None:
    """Identifiant du client propriétaire du compte pseudonymisé (None si aucun)."""
    if not account_key:
        return None
    if time.monotonic() - _CACHE["at"] > CACHE_TTL_S:
        salt = get_pii_salt()
        rows = conn.execute(
            "SELECT username, account_id FROM users WHERE role = 'client' AND active"
        ).fetchall()
        _CACHE["keys"] = {
            hashlib.sha256(
                (salt + (r["account_id"] if isinstance(r, dict) else r[1])).encode()
            ).hexdigest(): (r["username"] if isinstance(r, dict) else r[0])
            for r in rows
        }
        _CACHE["at"] = time.monotonic()
    return _CACHE["keys"].get(account_key)


def notify(
    conn: psycopg.Connection,
    username: str,
    template: tuple[str, str, str],
    tx: dict[str, Any],
    action: str | None = None,
) -> None:
    """Crée une notification à partir d'un modèle (niveau, titre, corps) et l'envoie en push.

    `action` : 'CONFIRM' pour demander au titulaire s'il est l'auteur de l'opération.
    """
    level, title, body = template
    amount = f"{float(tx.get('amount') or 0):,.2f}".replace(",", " ").replace(".", ",")
    text = body.format(type=TYPE_FR.get(tx.get("type"), "opération"), amount=amount)
    conn.execute(
        """INSERT INTO notifications (username, level, title, body, transaction_id, action)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        (username, level, title, text, tx.get("transaction_id"), action),
    )
    push.send(conn, username, title, text, tag=tx.get("transaction_id"))
