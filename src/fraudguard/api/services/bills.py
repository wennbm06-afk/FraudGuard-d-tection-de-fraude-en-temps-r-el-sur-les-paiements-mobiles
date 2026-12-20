"""Factures du client (base `bank`) : liste, paiement et suivi de la décision anti-fraude.

Payer une facture publie un paiement marchand dans Kafka (même circuit qu'un paiement saisi) ;
la facture passe en PENDING puis, d'après la décision de la couche speed :
APPROVE -> PAID, BLOCK -> UNPAID (paiement refusé), REVIEW -> reste PENDING (vérification).
Le verdict de l'analyste remplace ensuite cette décision (légitime -> PAID, fraude -> UNPAID).
"""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import HTTPException

from fraudguard.api.services.cases import FINAL_DECISION_SQL
from fraudguard.api.services.payments import PaymentIn, publish_payment, record_request
from fraudguard.common.config import Settings
from fraudguard.common.reference import REGIONS

BILL_LABEL = {"UNPAID": "À payer", "PENDING": "Paiement en cours", "PAID": "Payée"}


def next_status(status: str, decision: str | None) -> str:
    """Statut d'une facture dont le paiement a été décidé (None : pas encore décidé)."""
    if status == "PAID" or decision is None:
        return status
    return {"APPROVE": "PAID", "BLOCK": "UNPAID"}.get(decision, "PENDING")


def biller_dest(merchant_id: str) -> str:
    """Bénéficiaire au format du flux de transactions (MER-00042 -> M00042)."""
    return "M" + merchant_id.split("-", 1)[-1]


def _sync_pending(bank: psycopg.Connection, analytics: psycopg.Connection, account_id: str) -> None:
    """Applique aux factures non réglées la décision finale (couche speed, puis analyste)."""
    attempts = bank.execute(
        """SELECT bill_id, transaction_id, status, last_decision FROM bills
           WHERE account_id = %s AND status <> 'PAID' AND transaction_id IS NOT NULL""",
        (account_id,),
    ).fetchall()
    if not attempts:
        return
    decisions = {
        r["transaction_id"]: r["decision"]  # connexion analytics en dict_row (api/core/deps.py)
        for r in analytics.execute(
            f"""SELECT h.transaction_id, {FINAL_DECISION_SQL} AS decision
                FROM transactions_history h LEFT JOIN cases c USING (transaction_id)
                WHERE h.transaction_id = ANY(%s)""",  # noqa: S608 - expression fixe
            ([a[1] for a in attempts],),
        ).fetchall()
    }
    for bill_id, tx, status, last_decision in attempts:
        decision = decisions.get(tx)
        if decision is None or decision == last_decision:
            continue  # pas encore traitée par la couche speed, ou déjà appliquée
        new_status = next_status(status, decision)
        bank.execute(
            """UPDATE bills SET status = %s, last_decision = %s,
                      paid_at = CASE WHEN %s = 'PAID' THEN now() END
               WHERE bill_id = %s AND transaction_id = %s""",  # sauf si repayée entre-temps
            (new_status, decision, new_status, bill_id, tx),
        )
    bank.commit()


def list_bills(
    settings: Settings, analytics: psycopg.Connection, account_id: str
) -> list[dict[str, Any]]:
    """Factures du compte : à payer et en cours d'abord, puis les 10 dernières payées."""
    with psycopg.connect(settings.pg_bank_dsn, connect_timeout=10) as bank:
        _sync_pending(bank, analytics, account_id)
        cur = bank.execute(
            """(SELECT b.bill_id, b.service, b.reference, b.period, b.amount, b.due_date, b.status,
                       b.last_decision, b.paid_at, m.name AS biller
                FROM bills b JOIN merchants m USING (merchant_id)
                WHERE b.account_id = %s AND b.status <> 'PAID'
                ORDER BY b.due_date)
               UNION ALL
               (SELECT b.bill_id, b.service, b.reference, b.period, b.amount, b.due_date, b.status,
                       b.last_decision, b.paid_at, m.name
                FROM bills b JOIN merchants m USING (merchant_id)
                WHERE b.account_id = %s AND b.status = 'PAID'
                ORDER BY b.paid_at DESC LIMIT 10)""",
            (account_id, account_id),
        )
        cols = [c.name for c in cur.description]
        items = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    for b in items:
        b["amount"] = float(b["amount"])
        b["due_date"] = str(b["due_date"])
        b["paid_at"] = b["paid_at"].isoformat() if b["paid_at"] else None
        b["status_label"] = BILL_LABEL[b["status"]]
        if b["status"] == "UNPAID" and b["last_decision"] == "BLOCK":
            b["status_label"] = "Paiement refusé : à régler à nouveau"
        elif b["status"] == "PENDING" and b["last_decision"] == "REVIEW":
            b["status_label"] = "Paiement en vérification"
    return items


def pay_bill(
    settings: Settings,
    producer: Any,
    analytics: psycopg.Connection,
    account_id: str,
    bill_id: str,
) -> dict[str, Any]:
    """Paie une facture : publication du paiement dans Kafka, facture en PENDING."""
    with psycopg.connect(settings.pg_bank_dsn, connect_timeout=10) as bank:
        row = bank.execute(
            """SELECT b.amount, b.merchant_id, b.service, b.status, c.region
               FROM bills b JOIN accounts a USING (account_id) JOIN customers c USING (customer_id)
               WHERE b.bill_id = %s AND b.account_id = %s FOR UPDATE OF b""",
            (bill_id, account_id),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Facture introuvable")
        amount, merchant_id, service, status, region = row
        if status != "UNPAID":
            raise HTTPException(409, "Cette facture est déjà payée ou en cours de paiement")
        body = PaymentIn(
            type="PAYMENT",
            amount=float(amount),
            name_dest=biller_dest(merchant_id),
            channel="app",
            location=region if region in REGIONS else REGIONS[0],
            note=f"Facture {service}",
        )
        result = publish_payment(producer, settings, account_id, body)
        bank.execute(
            """UPDATE bills SET status = 'PENDING', transaction_id = %s, last_decision = NULL
               WHERE bill_id = %s""",
            (result["transaction_id"], bill_id),
        )
        bank.commit()
    record_request(analytics, account_id, body, result)
    return {**result, "bill_id": bill_id, "amount": float(amount), "service": service}
