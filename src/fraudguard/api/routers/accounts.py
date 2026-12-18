"""Comptes à risque : classement et profil de risque d'un compte pseudonymisé."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, Query

from fraudguard.api.core.deps import STAFF, User, db, rows
from fraudguard.api.services.risk import account_risk, top_risky_accounts

router = APIRouter(prefix="/api/accounts", tags=["comptes à risque"])


@router.get("/risk")
def risky_accounts(
    _: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
    min_score: float = Query(30, ge=0, le=100),
    limit: int = Query(50, ge=1, le=500),
) -> list[dict[str, Any]]:
    """Comptes les plus risqués (score 0-100) sur 30 jours d'activité."""
    return top_risky_accounts(conn, min_score, limit)


@router.get("/{account_key}")
def account_profile(
    account_key: str, _: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Indicateurs de risque, présence dans les listes et dernières opérations."""
    profile = account_risk(conn, account_key)
    profile["watchlists"] = rows(
        conn,
        """SELECT list_type, label, reason, created_by, created_at FROM watchlists
           WHERE value_key = %s AND (expires_at IS NULL OR expires_at > now())""",
        [account_key],
    )
    profile["transactions"] = rows(
        conn,
        """SELECT transaction_id, event_ts, type, amount, score, decision, rule_hits
           FROM transactions_history WHERE account_key = %s ORDER BY event_ts DESC LIMIT 20""",
        [account_key],
    )
    return profile
