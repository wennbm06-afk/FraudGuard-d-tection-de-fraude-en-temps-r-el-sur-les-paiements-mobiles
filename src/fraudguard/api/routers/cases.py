"""Dossiers d'enquête : file de travail des analystes et actions sur un dossier."""

from __future__ import annotations

from typing import Any, Literal

import psycopg
from fastapi import APIRouter, Depends, Query, Request

from fraudguard.api.core.deps import STAFF, User, audit, db, rows
from fraudguard.api.services.cases import CaseUpdate, update_case
from fraudguard.api.services.transactions import transaction_detail

router = APIRouter(prefix="/api", tags=["dossiers d'enquête"])

STATUS_FILTERS = {
    "open": "c.status IN ('NEW', 'IN_PROGRESS')",
    "closed": "c.status IN ('CONFIRMED_FRAUD', 'FALSE_POSITIVE')",
    "mine": "c.assignee = %s AND c.status IN ('NEW', 'IN_PROGRESS')",
}


@router.get("/cases")
def list_cases(
    user: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
    status: Literal["open", "closed", "all", "mine"] = "open",
    priority: Literal["LOW", "MEDIUM", "HIGH"] | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=200),
) -> dict[str, Any]:
    """File des dossiers : priorité haute d'abord, puis les plus récents."""
    where, params = [], []
    if status in STATUS_FILTERS:
        where.append(STATUS_FILTERS[status])
        if status == "mine":
            params.append(user.username)
    if priority:
        where.append("c.priority = %s")
        params.append(priority)
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    total = rows(conn, f"SELECT count(*) AS n FROM cases c {clause}", params)  # noqa: S608
    items = rows(
        conn,
        f"""WITH page AS (
              SELECT c.*, CASE c.priority WHEN 'HIGH' THEN 0 WHEN 'MEDIUM' THEN 1 ELSE 2 END AS rank
              FROM cases c {clause} ORDER BY rank, c.opened_at DESC, c.transaction_id
              LIMIT %s OFFSET %s)
            SELECT c.*, h.event_ts, h.type, h.amount, h.score, h.decision, h.decision_reason,
                   h.rule_hits, h.account_key, h.channel, h.location, h.score_source
            FROM page c LEFT JOIN transactions_history h USING (transaction_id)
            ORDER BY c.rank, c.opened_at DESC, c.transaction_id""",  # noqa: S608 - clauses fixes
        [*params, page_size, (page - 1) * page_size],
    )
    return {"total": total[0]["n"] if total else 0, "items": items}


@router.patch("/cases/{transaction_id}")
def patch_case(
    transaction_id: str,
    body: CaseUpdate,
    request: Request,
    user: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Statut, affectation, commentaire ; renvoie la fiche transaction mise à jour."""
    update_case(conn, user, transaction_id, body)
    audit(conn, user, "CASE_UPDATED", transaction_id, body.model_dump(exclude_none=True), request)
    conn.commit()
    return transaction_detail(conn, transaction_id)


@router.get("/analysts")
def analysts(_: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)) -> list[dict]:
    """Membres de l'équipe risque (pour l'affectation des dossiers)."""
    return rows(
        conn,
        """SELECT username, full_name, role FROM users
           WHERE role IN ('admin', 'analyst') AND active ORDER BY full_name""",
    )
