"""Listes noire et blanche.

- Liste noire (compte ou bénéficiaire) : blocage systématique, règle R09_LISTE_NOIRE.
- Liste blanche (bénéficiaire uniquement) : neutralise les règles de vérification.
L'identifiant saisi est pseudonymisé immédiatement (SHA-256 salé, comme en Silver) ; seul un
libellé masqué est conservé. La couche speed recharge les listes toutes les 60 s.
"""

from __future__ import annotations

import re
from typing import Any, Literal

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import STAFF, User, audit, db, rows
from fraudguard.api.services.payments import account_key

router = APIRouter(prefix="/api/watchlists", tags=["listes noire / blanche"])

ID_PATTERNS = {"ACCOUNT": r"^ACC-\d{7}$", "BENEFICIARY": r"^[CM]\d+$"}


class WatchlistIn(BaseModel):
    """Ajout : identifiant en clair (pseudonymisé aussitôt) ou clé déjà pseudonymisée."""

    list_type: Literal["BLACK", "WHITE"]
    entity_type: Literal["ACCOUNT", "BENEFICIARY"]
    value: str | None = Field(default=None, max_length=40)
    key: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    reason: str = Field(min_length=3, max_length=300)
    days: int | None = Field(default=None, ge=1, le=3650, description="durée de validité")


def mask(value: str) -> str:
    """Libellé affichable sans révéler l'identifiant (ex. C666•••0001)."""
    return value[:4] + "•••" + value[-4:] if len(value) > 8 else value[:2] + "•••"


def resolve_key(body: WatchlistIn) -> tuple[str, str]:
    """(clé pseudonymisée, libellé masqué) de l'entrée."""
    if body.key:
        return body.key, f"clé {body.key[:10]}…"
    if not body.value:
        raise HTTPException(422, "Identifiant ou clé requis")
    value = body.value.strip().upper()
    if not re.match(ID_PATTERNS[body.entity_type], value):
        raise HTTPException(422, "Identifiant invalide (ACC-0000042 ou C123… / M123…)")
    return account_key(value), mask(value)


@router.get("")
def list_entries(_: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)) -> list:
    """Toutes les entrées (actives et expirées)."""
    return rows(
        conn,
        """SELECT *, (expires_at IS NULL OR expires_at > now()) AS active
           FROM watchlists ORDER BY created_at DESC""",
    )


@router.post("", status_code=201)
def add_entry(
    body: WatchlistIn,
    request: Request,
    user: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Ajoute une entrée (prise en compte par la couche speed sous 60 s)."""
    if body.list_type == "WHITE" and body.entity_type == "ACCOUNT":
        raise HTTPException(422, "La liste blanche ne concerne que les bénéficiaires")
    key, label = resolve_key(body)
    try:
        row = conn.execute(
            """INSERT INTO watchlists (list_type, entity_type, value_key, label, reason,
                                       created_by, expires_at)
               VALUES (%s, %s, %s, %s, %s, %s,
                       CASE WHEN %s::int IS NULL THEN NULL
                            ELSE now() + make_interval(days => %s::int) END)
               RETURNING *""",
            (body.list_type, body.entity_type, key, label, body.reason, user.username,
             body.days, body.days),
        ).fetchone()  # fmt: skip
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(409, "Déjà présent dans cette liste") from exc
    audit(conn, user, "WATCHLIST_ADDED", label, body.model_dump(exclude={"value", "key"}), request)
    conn.commit()
    return row


@router.delete("/{entry_id}")
def remove_entry(
    entry_id: int,
    request: Request,
    user: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Retire une entrée."""
    row = conn.execute("DELETE FROM watchlists WHERE id = %s RETURNING *", (entry_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Entrée inconnue")
    audit(conn, user, "WATCHLIST_REMOVED", row["label"], {"list": row["list_type"]}, request)
    conn.commit()
    return {"ok": True}
