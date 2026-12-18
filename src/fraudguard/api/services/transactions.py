"""Fiche transaction : score, décision, règles, dossier, chronologie et historique du compte."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import HTTPException

from fraudguard.api.core.deps import rows


def transaction_detail(conn: psycopg.Connection, transaction_id: str) -> dict[str, Any]:
    """Score, décision, règles (avec libellés), dossier, chronologie et historique du compte."""
    found = rows(
        conn, "SELECT * FROM transactions_history WHERE transaction_id = %s", [transaction_id]
    )
    if not found:
        raise HTTPException(404, "Transaction inconnue ou pas encore scorée")
    tx = found[0]
    catalog = {r["code"]: r for r in rows(conn, "SELECT code, name, action FROM business_rules")}
    tx["rules"] = [
        catalog.get(code, {"code": code, "name": code, "action": "?"})
        for code in (tx.get("rule_hits") or "").split(",")
        if code
    ]
    case = rows(conn, "SELECT * FROM cases WHERE transaction_id = %s", [transaction_id])
    tx["case"] = case[0] if case else None
    tx["events"] = rows(
        conn, "SELECT * FROM case_events WHERE transaction_id = %s ORDER BY ts", [transaction_id]
    )
    tx["account_history"] = rows(
        conn,
        """SELECT transaction_id, event_ts, type, amount, decision, score
           FROM transactions_history WHERE account_key = %s AND transaction_id <> %s
           ORDER BY event_ts DESC LIMIT 10""",
        [tx["account_key"], transaction_id],
    )
    return tx
