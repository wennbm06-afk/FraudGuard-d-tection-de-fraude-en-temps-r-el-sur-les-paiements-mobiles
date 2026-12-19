"""Factures : génération déterministe, cycle de statut piloté par la décision anti-fraude."""

from __future__ import annotations

from datetime import date

from fastapi.testclient import TestClient

from fraudguard.api.app import app
from fraudguard.api.services.bills import biller_dest, next_status
from fraudguard.api.services.payments import PaymentIn
from fraudguard.common.config import get_settings
from fraudguard.ingestion.generate_bills import SERVICES, build_bills

BILLERS = {"factures": ["MER-00010", "MER-00020"], "telecom": ["MER-00030"]}
ACCOUNTS = [f"ACC-{i:07d}" for i in range(1, 201)]


def test_build_bills_is_deterministic_and_valid():
    period = date(2026, 12, 1)
    a = build_bills(ACCOUNTS, BILLERS, period, seed=42)
    assert a == build_bills(ACCOUNTS, BILLERS, period, seed=42)  # relance : mêmes factures
    assert a != build_bills(ACCOUNTS, BILLERS, date(2027, 1, 1), seed=42)  # autre mois
    assert len({b[0] for b in a}) == len(a)  # identifiants uniques
    for bill_id, account, merchant, service, _ref, month, amount, due in a:
        category, low, high = SERVICES[service]
        assert merchant in BILLERS[category] and account in ACCOUNTS
        assert low <= amount <= high and month == "2026-12" and due.month == 12
        assert bill_id.startswith("FAC-202612-")
    per_account = {}
    for b in a:
        per_account.setdefault(b[1], []).append(b[3])
    assert all(1 <= len(s) <= 3 and len(set(s)) == len(s) for s in per_account.values())


def test_bill_status_follows_decision():
    assert next_status("PENDING", None) == "PENDING"  # pas encore scorée
    assert next_status("PENDING", "APPROVE") == "PAID"
    assert next_status("PENDING", "BLOCK") == "UNPAID"  # refusée : à régler de nouveau
    assert next_status("PENDING", "REVIEW") == "PENDING"  # vérification analyste
    assert next_status("PAID", "BLOCK") == "PAID"  # une facture payée ne change plus


def test_biller_is_a_valid_payment_destination():
    dest = biller_dest("MER-00042")
    assert dest == "M00042"
    PaymentIn(type="PAYMENT", amount=120.5, name_dest=dest)  # format accepté par le flux


def test_bill_routes_require_client_token():
    app.state.settings = get_settings()
    client = TestClient(app)  # sans lifespan : ni Kafka ni PostgreSQL
    assert client.get("/api/me/bills").status_code in (401, 503)
    assert client.post("/api/me/bills/FAC-202612-0000001/pay").status_code in (401, 503)
