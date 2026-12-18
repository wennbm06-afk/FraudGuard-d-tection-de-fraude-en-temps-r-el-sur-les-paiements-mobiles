"""Rapport d'activité anti-fraude sur une période (imprimable en PDF depuis le navigateur)."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends

from fraudguard.api.core.deps import STAFF, User, db, rows
from fraudguard.api.services.risk import top_risky_accounts

router = APIRouter(prefix="/api/reports", tags=["rapports"])


@router.get("/summary")
def summary(
    _: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    """Totaux, ventilation par type, dossiers, règles, évolution quotidienne, comptes à risque."""
    where, params = [], []
    if date_from:
        where.append("h.event_ts >= %s::date")
        params.append(date_from)
    if date_to:
        where.append("h.event_ts < %s::date + 1")
        params.append(date_to)
    clause = ("WHERE " + " AND ".join(where)) if where else ""

    def query(sql: str) -> list[dict[str, Any]]:
        return rows(conn, sql.format(clause=clause), params)

    totals = query(
        """SELECT count(*) AS nb, sum(amount) AS volume,
                  count(*) FILTER (WHERE decision = 'BLOCK') AS blocked,
                  sum(amount) FILTER (WHERE decision = 'BLOCK') AS blocked_amount,
                  count(*) FILTER (WHERE decision = 'REVIEW') AS review,
                  count(*) FILTER (WHERE is_fraud = 1) AS frauds,
                  count(*) FILTER (WHERE is_fraud = 1 AND decision <> 'APPROVE') AS frauds_caught,
                  sum(amount) FILTER (WHERE is_fraud = 1) AS fraud_amount,
                  min(event_ts) AS first_ts, max(event_ts) AS last_ts
           FROM transactions_history h {clause}"""
    )
    by_type = query(
        """SELECT type, count(*) AS nb, count(*) FILTER (WHERE decision = 'BLOCK') AS blocked,
                  count(*) FILTER (WHERE decision = 'REVIEW') AS review,
                  count(*) FILTER (WHERE is_fraud = 1) AS frauds, sum(amount) AS volume
           FROM transactions_history h {clause} GROUP BY type ORDER BY nb DESC"""
    )
    cases = query(
        """SELECT c.status, count(*) AS n FROM cases c
           JOIN transactions_history h USING (transaction_id) {clause} GROUP BY c.status"""
    )
    rules = query(
        """SELECT code, count(*) AS hits, count(*) FILTER (WHERE h.is_fraud = 1) AS true_frauds
           FROM transactions_history h
           CROSS JOIN LATERAL unnest(string_to_array(nullif(h.rule_hits, ''), ',')) AS code
           {clause} GROUP BY code ORDER BY hits DESC"""
    )
    daily = query(
        """SELECT h.event_ts::date AS day, count(*) AS nb,
                  count(*) FILTER (WHERE decision = 'BLOCK') AS blocked,
                  count(*) FILTER (WHERE is_fraud = 1) AS frauds
           FROM transactions_history h {clause} GROUP BY 1 ORDER BY 1"""
    )
    return {
        "period": {"from": date_from, "to": date_to},
        "totals": totals[0] if totals else {},
        "by_type": by_type,
        "cases": {c["status"]: c["n"] for c in cases},
        "rules": rules,
        "daily": daily,
        "risky_accounts": top_risky_accounts(conn, 50, 10),
    }
