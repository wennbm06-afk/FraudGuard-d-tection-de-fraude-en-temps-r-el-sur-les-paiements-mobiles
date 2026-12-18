"""Transactions : historique consolidé (batch + temps réel), fiche, flux SSE, simulateur."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any, Literal

import psycopg
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import StreamingResponse

from fraudguard.api.core.deps import STAFF, User, audit, db, rows
from fraudguard.api.services.payments import PaymentIn, publish_payment
from fraudguard.api.services.transactions import transaction_detail

router = APIRouter(prefix="/api", tags=["transactions"])

SORTS = {"date": "event_ts DESC", "score": "score DESC NULLS LAST", "amount": "amount DESC"}


@router.get("/transactions")
def search_transactions(
    _: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
    q: str | None = Query(None, max_length=80, description="début d'identifiant ou de clé compte"),
    date_from: str | None = None,
    date_to: str | None = None,
    type: str | None = None,
    decision: Literal["APPROVE", "REVIEW", "BLOCK"] | None = None,
    source: Literal["speed", "batch"] | None = None,
    rule: str | None = Query(None, max_length=40),
    min_score: float | None = Query(None, ge=0, le=1),
    min_amount: float | None = Query(None, ge=0),
    sort: Literal["date", "score", "amount"] = "date",
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=200),
) -> dict[str, Any]:
    """Recherche multicritère paginée dans la vue `transactions_history`."""
    where: list[str] = []
    params: list[Any] = []
    if q:
        where.append("(h.transaction_id LIKE %s OR h.account_key LIKE %s)")
        params += [f"{q}%", f"{q}%"]
    if date_from:
        where.append("h.event_ts >= %s::date")
        params.append(date_from)
    if date_to:
        where.append("h.event_ts < %s::date + 1")
        params.append(date_to)
    for col, value in (("type", type), ("decision", decision), ("score_source", source)):
        if value:
            where.append(f"h.{col} = %s")
            params.append(value)
    if rule:
        where.append("%s = ANY(string_to_array(h.rule_hits, ','))")
        params.append(rule)
    if min_score is not None:
        where.append("h.score >= %s")
        params.append(min_score)
    if min_amount is not None:
        where.append("h.amount >= %s")
        params.append(min_amount)
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    total = rows(conn, f"SELECT count(*) AS n FROM transactions_history h {clause}", params)  # noqa: S608
    items = rows(
        conn,
        f"""SELECT h.*, c.status AS case_status FROM transactions_history h
            LEFT JOIN cases c USING (transaction_id) {clause}
            ORDER BY h.{SORTS[sort]} LIMIT %s OFFSET %s""",  # noqa: S608 - clauses fixes
        [*params, page_size, (page - 1) * page_size],
    )
    return {"total": total[0]["n"] if total else 0, "page": page, "items": items}


@router.get("/transactions/{transaction_id}")
def get_transaction(
    transaction_id: str, _: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Fiche détaillée d'une transaction."""
    return transaction_detail(conn, transaction_id)


@router.get("/stream")
async def stream(request: Request, _: User = Depends(STAFF)) -> StreamingResponse:
    """Flux Server-Sent Events : décisions temps réel (`event: score`) et réponses des
    titulaires à « Est-ce bien vous ? » (`event: client`)."""
    hub = request.app.state.hub
    queue = hub.subscribe()

    async def events() -> AsyncIterator[str]:
        try:
            yield "retry: 3000\n\n"
            while not await request.is_disconnected():
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=15)
                    kind = item.get("kind", "score")
                    yield f"event: {kind}\ndata: {json.dumps(item, default=str)}\n\n"
                except TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            hub.unsubscribe(queue)

    return StreamingResponse(events(), media_type="text/event-stream")


@router.post("/simulate", status_code=202, tags=["démonstration"])
def simulate(
    body: PaymentIn,
    request: Request,
    account_id: str = Query(pattern=r"^ACC-\d{7}$"),
    user: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Injecte une transaction de test pour un compte donné (recette des règles)."""
    result = publish_payment(
        request.app.state.producer, request.app.state.settings, account_id, body
    )
    audit(conn, user, "SIMULATION", result["transaction_id"], {"account_id": account_id}, request)
    conn.commit()
    return result
