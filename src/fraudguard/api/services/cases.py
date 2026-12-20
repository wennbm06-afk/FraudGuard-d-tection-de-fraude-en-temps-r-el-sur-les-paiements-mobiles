"""Dossiers d'enquête : ouverture automatique et cycle de vie.

    NEW ──► IN_PROGRESS ──► CONFIRMED_FRAUD  (fraude avérée)
                      └───► FALSE_POSITIVE   (opération légitime)

- Toute décision REVIEW ou BLOCK ouvre un dossier (priorité HIGH si BLOCK) : la décision
  automatique est toujours soumise à une revue humaine (RGPD, article 22).
- Chaque action (ouverture, statut, affectation, commentaire) est historisée dans
  `case_events` : la chronologie complète est affichée dans la fiche transaction.
- Un commentaire est obligatoire pour clôturer ; le client est alors notifié.
- Les verdicts des analystes servent d'étiquettes au réentraînement (`ml.feedback`).
- Le titulaire répond à « Est-ce bien vous ? » depuis l'application (événement `CLIENT`) :
  « non » passe le dossier en priorité haute ; « oui » est une information pour l'analyste,
  qui garde la décision (un fraudeur en possession du téléphone pourrait répondre « oui ») :
  `client_verified` indique si la réponse a été signée par passkey (biométrie).
"""

from __future__ import annotations

from typing import Any, Literal

import psycopg
from fastapi import HTTPException
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import User, rows
from fraudguard.api.services.notifications import (
    CASE_MESSAGES,
    CLIENT_ANSWER_MESSAGES,
    client_for_key,
    notify,
)

CASE_STATUSES = ("NEW", "IN_PROGRESS", "CONFIRMED_FRAUD", "FALSE_POSITIVE")
CLOSED = ("CONFIRMED_FRAUD", "FALSE_POSITIVE")
CLIENT_ANSWERS = ("YES", "NO")
# Décision finale d'une opération (SQL) : le verdict de l'analyste remplace la décision automatique.
# Alias attendus : `h` (transaction scorée) et `c` (dossier, en LEFT JOIN).
FINAL_DECISION_SQL = """CASE c.status WHEN 'FALSE_POSITIVE' THEN 'APPROVE'
                                       WHEN 'CONFIRMED_FRAUD' THEN 'BLOCK'
                                       ELSE h.decision END"""

_OPEN = """INSERT INTO cases (transaction_id, priority) VALUES (%s, %s)
           ON CONFLICT (transaction_id) DO NOTHING"""
_EVENT = """INSERT INTO case_events (transaction_id, username, event, from_value, to_value, comment)
            VALUES (%s, %s, %s, %s, %s, %s)"""


class CaseUpdate(BaseModel):
    """Action d'un analyste sur un dossier."""

    status: Literal["NEW", "IN_PROGRESS", "CONFIRMED_FRAUD", "FALSE_POSITIVE"] | None = None
    assignee: str | None = Field(default=None, max_length=60)
    comment: str | None = Field(default=None, max_length=1000)


def log_event(
    conn: psycopg.Connection,
    transaction_id: str,
    username: str,
    event: str,
    from_value: str | None = None,
    to_value: str | None = None,
    comment: str | None = None,
) -> None:
    """Ajoute une entrée à la chronologie du dossier."""
    conn.execute(_EVENT, (transaction_id, username, event, from_value, to_value, comment))


def open_case(
    conn: psycopg.Connection,
    transaction_id: str,
    priority: str,
    opened_by: str = "système",
    comment: str | None = None,
) -> bool:
    """Ouvre un dossier s'il n'existe pas encore (idempotent). Renvoie True s'il a été créé."""
    created = conn.execute(_OPEN, (transaction_id, priority)).rowcount > 0
    if created:
        log_event(conn, transaction_id, opened_by, "OPENED", to_value="NEW", comment=comment)
    return created


def open_case_for_decision(conn: psycopg.Connection, score: dict[str, Any]) -> bool:
    """Dossier ouvert par la couche temps réel pour une décision REVIEW ou BLOCK."""
    rules = f", règles {score['rule_hits']}" if score.get("rule_hits") else ""
    comment = (
        f"{score['decision']} : {score.get('decision_reason')} "
        f"(score {float(score.get('score') or 0):.3f}{rules})"
    )
    priority = "HIGH" if score["decision"] == "BLOCK" else "MEDIUM"
    return open_case(conn, score["transaction_id"], priority, comment=comment)


def update_case(
    conn: psycopg.Connection, user: User, transaction_id: str, body: CaseUpdate
) -> None:
    """Applique statut, affectation et/ou commentaire (sans commit : géré par l'appelant)."""
    if body.status in CLOSED and not (body.comment or "").strip():
        raise HTTPException(422, "Un commentaire est obligatoire pour clôturer un dossier")
    case = conn.execute(
        "SELECT status, assignee FROM cases WHERE transaction_id = %s FOR UPDATE",
        (transaction_id,),
    ).fetchone()
    if not case:  # dossier ouvert manuellement depuis l'historique
        open_case(conn, transaction_id, "MEDIUM", opened_by=user.username)
        case = {"status": "NEW", "assignee": None}

    if body.status and body.status != case["status"]:
        conn.execute(
            """UPDATE cases SET status = %s, updated_at = now(),
                      closed_at = CASE WHEN %s IN ('CONFIRMED_FRAUD', 'FALSE_POSITIVE')
                                       THEN now() ELSE NULL END,
                      assignee = coalesce(assignee, %s)
               WHERE transaction_id = %s""",
            (body.status, body.status, user.username, transaction_id),
        )
        log_event(
            conn, transaction_id, user.username, "STATUS", case["status"], body.status, body.comment
        )
        _notify_owner(conn, transaction_id, body.status)
    elif body.comment:
        log_event(conn, transaction_id, user.username, "COMMENT", comment=body.comment)

    if body.assignee is not None and body.assignee != case["assignee"]:
        conn.execute(
            """UPDATE cases SET assignee = nullif(%s, ''), updated_at = now()
               WHERE transaction_id = %s""",
            (body.assignee, transaction_id),
        )
        log_event(
            conn, transaction_id, user.username, "ASSIGN", case["assignee"], body.assignee or None
        )


def _notify_owner(conn: psycopg.Connection, transaction_id: str, status: str) -> None:
    """Informe le client titulaire du compte du résultat de l'enquête."""
    if status not in CASE_MESSAGES:
        return
    tx = rows(
        conn, "SELECT * FROM transactions_history WHERE transaction_id = %s", [transaction_id]
    )
    owner = client_for_key(conn, tx[0]["account_key"]) if tx else None
    if owner:
        notify(conn, owner, CASE_MESSAGES[status], tx[0])


def record_client_answer(
    conn: psycopg.Connection,
    username: str,
    tx: dict[str, Any],
    answer: str,
    verified: bool,
) -> dict[str, Any]:
    """Verse au dossier la réponse du titulaire (sans commit : géré par l'appelant).

    409 si le dossier est clos ou si le client a déjà répondu (une seule réponse, non modifiable).
    """
    if answer not in CLIENT_ANSWERS:
        raise HTTPException(422, "Réponse attendue : YES ou NO")
    transaction_id = tx["transaction_id"]
    open_case(conn, transaction_id, "MEDIUM")  # dossier absent (rejeu) : ouvert ici
    case = conn.execute(
        "SELECT status, priority, client_answer FROM cases WHERE transaction_id = %s FOR UPDATE",
        (transaction_id,),
    ).fetchone()
    if case["client_answer"] or case["status"] in CLOSED:
        raise HTTPException(409, "Cette opération a déjà été traitée")
    priority = "HIGH" if answer == "NO" else case["priority"]
    conn.execute(
        """UPDATE cases SET client_answer = %s, client_verified = %s, client_answered_at = now(),
                  priority = %s, updated_at = now()
           WHERE transaction_id = %s""",
        (answer, verified, priority, transaction_id),
    )
    proof = "vérifiée par passkey (biométrie)" if verified else "sans vérification biométrique"
    comment = (
        f"Le titulaire confirme être l'auteur de l'opération ({proof})"
        if answer == "YES"
        else f"Le titulaire déclare ne pas être l'auteur de l'opération ({proof})"
    )
    if priority != case["priority"]:
        comment += f" : priorité {case['priority']} → {priority}"
    log_event(conn, transaction_id, username, "CLIENT", None, answer, comment)
    conn.execute(
        """UPDATE notifications SET read_at = coalesce(read_at, now())
           WHERE username = %s AND transaction_id = %s AND action = 'CONFIRM'""",
        (username, transaction_id),
    )
    notify(conn, username, CLIENT_ANSWER_MESSAGES[answer], tx)
    return {"answer": answer, "verified": verified, "priority": priority}
