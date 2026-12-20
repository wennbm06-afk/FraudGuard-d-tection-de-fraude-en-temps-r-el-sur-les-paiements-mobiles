"""Espace client (application mobile) : compte, paiements, historique personnel.

Le client ne voit que SES opérations et leur statut ; ni le score ni les règles déclenchées ne
lui sont exposés (ils renseigneraient un fraudeur sur les seuils). La clé pseudonymisée de
son compte est recalculée côté serveur (SHA-256 salé, même calcul que Silver) à partir du
compte rattaché à son profil.

« Est-ce bien vous ? » : pour une opération retenue ou bloquée, le client répond oui ou non ;
s'il a une passkey, le « oui » doit être signé par biométrie (WebAuthn) sur son appareil.
"""

from __future__ import annotations

from typing import Any, Literal

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import CLIENT, User, audit, db, rows
from fraudguard.api.services import passkeys
from fraudguard.api.services.bills import list_bills, pay_bill
from fraudguard.api.services.cases import CLOSED, FINAL_DECISION_SQL, record_client_answer
from fraudguard.api.services.notifications import CONFIRM_DECISIONS
from fraudguard.api.services.payments import (
    PaymentIn,
    account_key,
    publish_payment,
    record_request,
    status_label,
)
from fraudguard.common.config import Settings

router = APIRouter(prefix="/api/me", tags=["client"])


@router.get("/account")
def my_account(
    request: Request, user: User = Depends(CLIENT), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Compte rattaché, plafond journalier et consommation du jour."""
    settings: Settings = request.app.state.settings
    info: dict[str, Any] = {"account_id": user.account_id, "full_name": user.full_name}
    try:
        with psycopg.connect(settings.pg_bank_dsn, connect_timeout=3) as bank:
            acc = bank.execute(
                """SELECT a.daily_limit, a.status, a.opened_at, c.segment, c.region,
                          c.first_name || ' ' || c.last_name AS holder
                   FROM accounts a JOIN customers c USING (customer_id)
                   WHERE a.account_id = %s""",
                (user.account_id,),
            ).fetchone()
        if acc:
            info.update(
                daily_limit=float(acc[0]),
                status=acc[1],
                opened_at=str(acc[2]),
                segment=acc[3],
                region=acc[4],
            )
            # Nom du titulaire lu à la source (`bank`) et montré au seul client : il n'est
            # jamais copié dans la base analytics (aucune PII en clair hors bank / Bronze).
            info["full_name"] = acc[5] or user.full_name
    except psycopg.Error:
        info["status"] = "INCONNU"
    key = account_key(user.account_id)
    today = rows(
        conn,
        f"""SELECT coalesce(sum(amount) FILTER
                     (WHERE decision = 'APPROVE' AND type <> 'CASH_IN'), 0) AS spent,
                   count(*) AS nb,
                   count(*) FILTER (WHERE decision = 'BLOCK') AS blocked
            FROM (SELECT h.amount, h.type, {FINAL_DECISION_SQL} AS decision
                  FROM live_scores h LEFT JOIN cases c USING (transaction_id)
                  WHERE h.account_key = %s AND h.event_ts >= date_trunc('day', now())) t""",  # noqa: S608
        (key,),
    )
    info["today"] = today[0] if today else {"spent": 0, "nb": 0, "blocked": 0}
    if "daily_limit" in info:
        info["remaining"] = max(info["daily_limit"] - float(info["today"]["spent"]), 0.0)
    return info


@router.get("/transactions")
def my_transactions(
    user: User = Depends(CLIENT),
    conn: psycopg.Connection = Depends(db),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    decision: Literal["APPROVE", "REVIEW", "BLOCK"] | None = None,
) -> dict[str, Any]:
    """Historique personnel (temps réel + historique consolidé), du plus récent au plus ancien.

    La décision affichée est la décision finale (verdict de l'analyste s'il existe). Sans filtre,
    les paiements envoyés et pas encore décidés apparaissent « En cours d'analyse »."""
    key = account_key(user.account_id)
    decided = f"""SELECT h.transaction_id, h.event_ts, h.type, h.amount, h.channel, h.location,
                         {FINAL_DECISION_SQL} AS decision
                  FROM transactions_history h LEFT JOIN cases c USING (transaction_id)
                  WHERE h.account_key = %s"""  # noqa: S608 - expression fixe
    params: list[Any] = [key]
    if decision:
        source = f"{decided} AND {FINAL_DECISION_SQL} = %s"
        params.append(decision)
    else:
        source = f"""{decided} UNION ALL
            SELECT p.transaction_id, p.submitted_at, p.type, p.amount, p.channel, p.location, NULL
            FROM payment_requests p WHERE p.account_key = %s AND NOT EXISTS
              (SELECT 1 FROM transactions_history h WHERE h.transaction_id = p.transaction_id)"""
        params.append(key)
    total = rows(conn, f"SELECT count(*) AS n FROM ({source}) t", params)  # noqa: S608
    items = rows(
        conn,
        f"""SELECT * FROM ({source}) t
            ORDER BY event_ts DESC LIMIT %s OFFSET %s""",  # noqa: S608 - clauses fixes
        [*params, page_size, (page - 1) * page_size],
    )
    return {"total": total[0]["n"] if total else 0, "items": [status_label(r) for r in items]}


@router.post("/payments", status_code=202)
def pay(
    body: PaymentIn,
    request: Request,
    user: User = Depends(CLIENT),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Initie un paiement ; la décision arrive via la couche speed (GET /payments/{id})."""
    result = publish_payment(
        request.app.state.producer, request.app.state.settings, user.account_id, body
    )
    record_request(conn, user.account_id, body, result)
    audit(
        conn,
        user,
        "PAYMENT_SUBMITTED",
        result["transaction_id"],
        {"type": body.type, "amount": body.amount},
        request,
    )
    conn.commit()
    return result


@router.get("/bills")
def my_bills(
    request: Request, user: User = Depends(CLIENT), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Factures du client : à payer, en cours de paiement et dernières payées."""
    items = list_bills(request.app.state.settings, conn, user.account_id)
    unpaid = [b for b in items if b["status"] == "UNPAID"]
    return {
        "items": items,
        "to_pay": len(unpaid),
        "to_pay_amount": sum(b["amount"] for b in unpaid),
    }


@router.post("/bills/{bill_id}/pay", status_code=202)
def pay_my_bill(
    bill_id: str,
    request: Request,
    user: User = Depends(CLIENT),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Paie une facture (paiement marchand publié dans Kafka, décision de la couche speed)."""
    result = pay_bill(
        request.app.state.settings, request.app.state.producer, conn, user.account_id, bill_id
    )
    audit(
        conn,
        user,
        "BILL_PAYMENT_SUBMITTED",
        result["transaction_id"],
        {"bill_id": bill_id, "amount": result["amount"]},
        request,
    )
    conn.commit()
    return result


@router.get("/payments/{transaction_id}")
def payment_status(
    transaction_id: str, user: User = Depends(CLIENT), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Décision d'un paiement du client (404 tant que la couche speed ne l'a pas traité)."""
    found = rows(
        conn,
        """SELECT transaction_id, event_ts, scored_ts, type, amount, decision
           FROM live_scores WHERE transaction_id = %s AND account_key = %s""",
        (transaction_id, account_key(user.account_id)),
    )
    if not found:
        raise HTTPException(404, "Paiement en cours d'analyse")
    return status_label(found[0])


@router.get("/notifications")
def my_notifications(
    user: User = Depends(CLIENT), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """50 dernières notifications et nombre de non lues (`pending` : confirmation attendue)."""
    items = rows(
        conn,
        """SELECT n.*, (n.action = 'CONFIRM' AND c.client_answer IS NULL
                        AND coalesce(c.status, 'NEW') IN ('NEW', 'IN_PROGRESS')) AS pending
           FROM notifications n LEFT JOIN cases c USING (transaction_id)
           WHERE n.username = %s ORDER BY n.ts DESC LIMIT 50""",
        (user.username,),
    )
    return {"unread": sum(1 for n in items if n["read_at"] is None), "items": items}


@router.post("/notifications/read")
def read_notifications(
    user: User = Depends(CLIENT), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Marque toutes les notifications comme lues."""
    conn.execute(
        "UPDATE notifications SET read_at = now() WHERE username = %s AND read_at IS NULL",
        (user.username,),
    )
    conn.commit()
    return {"ok": True}


# --------------------------------------------------------------------------- « Est-ce bien vous ? »
class ConfirmIn(BaseModel):
    """Réponse du titulaire ; `credential` : signature WebAuthn (obligatoire pour « oui » si le
    client a une passkey)."""

    answer: Literal["YES", "NO"]
    challenge_id: str | None = Field(default=None, max_length=64)
    credential: dict[str, Any] | None = None


def _my_pending_tx(conn: psycopg.Connection, user: User, transaction_id: str) -> dict[str, Any]:
    """Opération du client en attente de confirmation (404 / 409 sinon)."""
    found = rows(
        conn,
        """SELECT h.transaction_id, h.type, h.amount, h.decision, h.event_ts,
                  c.status, c.client_answer
           FROM transactions_history h LEFT JOIN cases c USING (transaction_id)
           WHERE h.transaction_id = %s AND h.account_key = %s""",
        (transaction_id, account_key(user.account_id)),
    )
    if not found:
        raise HTTPException(404, "Opération introuvable")
    tx = found[0]
    if tx["decision"] not in CONFIRM_DECISIONS or tx["client_answer"] or tx["status"] in CLOSED:
        raise HTTPException(409, "Aucune confirmation n'est attendue pour cette opération")
    return tx


@router.post("/transactions/{transaction_id}/confirm/options")
def confirm_options(
    transaction_id: str,
    request: Request,
    user: User = Depends(CLIENT),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Défi biométrique lié à cette opération (`passkey: false` si le client n'en a aucune)."""
    _my_pending_tx(conn, user, transaction_id)
    if not passkeys.has_passkey(conn, user.username):
        return {"passkey": False}
    options = passkeys.authentication_options(
        conn, request, f"confirm:{transaction_id}", user.username
    )
    conn.commit()
    return {"passkey": True, **options}


@router.post("/transactions/{transaction_id}/confirm")
def confirm(
    transaction_id: str,
    body: ConfirmIn,
    request: Request,
    user: User = Depends(CLIENT),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Enregistre la réponse « oui, c'est moi » / « non, ce n'est pas moi » dans le dossier."""
    tx = _my_pending_tx(conn, user, transaction_id)
    verified = False
    if body.credential and body.challenge_id:
        passkeys.verify_assertion(
            conn,
            request,
            body.challenge_id,
            f"confirm:{transaction_id}",
            body.credential,
            username=user.username,
        )
        verified = True
    elif body.answer == "YES" and passkeys.has_passkey(conn, user.username):
        raise HTTPException(403, "Validation biométrique requise pour confirmer")
    result = record_client_answer(conn, user.username, tx, body.answer, verified)
    audit(conn, user, "CLIENT_CONFIRMATION", transaction_id, result, request)
    conn.commit()
    hub = getattr(request.app.state, "hub", None)
    if hub:
        hub.publish({"kind": "client", "transaction_id": transaction_id, **result})
    return result
