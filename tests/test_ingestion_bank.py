"""Tests de l'étape 2 : générateur de la base bank et connecteur Debezium (sans base ni Kafka)."""

from __future__ import annotations

import re

from fraudguard.common import ids
from fraudguard.ingestion import generate_customers as gen
from fraudguard.ingestion.register_debezium import load_connector


def test_customers_are_deterministic() -> None:
    """Même graine -> mêmes clients ; graine différente -> clients différents."""
    a = gen.build_customers(200, seed=7)
    b = gen.build_customers(200, seed=7)
    c = gen.build_customers(200, seed=8)
    assert a == b
    assert a != c


def test_customer_fields() -> None:
    """Formats des identifiants, CIN uniques, régions et segments autorisés."""
    customers = gen.build_customers(2_000)
    assert customers[0][0] == "CUS-0000001"
    cins = [c[5] for c in customers]
    assert len(set(cins)) == len(cins)
    assert all(re.fullmatch(r"[A-Z]{1,2}\d{5,6}", cin) for cin in cins)
    assert all(re.fullmatch(r"\+212[67]\d{8}", c[3]) for c in customers)
    assert all("@" in c[4] for c in customers)
    assert {c[6] for c in customers} <= set(gen.REGIONS)
    assert {c[7] for c in customers} <= set(gen.SEGMENTS)


def test_accounts_reference_customers_and_respect_limits() -> None:
    """Chaque compte référence un client existant ; plafonds dans la plage du segment."""
    customers = gen.build_customers(1_000)
    accounts = gen.build_accounts(customers)
    by_id = {c[0]: c for c in customers}
    assert len(customers) <= len(accounts) <= 2 * len(customers)
    assert len({a[0] for a in accounts}) == len(accounts)
    for _acc_id, cust_id, limit, status, _opened in accounts:
        _, low, high = gen.SEGMENTS[by_id[cust_id][7]]
        assert low - 100 <= limit <= high + 100
        assert status in gen.ACCOUNT_STATUSES


def test_paysim_mapping_is_stable() -> None:
    """La correspondance nameOrig -> compte est déterministe et répartie sur tous les comptes."""
    assert ids.paysim_account_id("C1231006815", 1000) == ids.paysim_account_id("C1231006815", 1000)
    indexes = {ids.paysim_account_index(f"C{i}", 50) for i in range(5_000)}
    assert indexes == set(range(50))


def test_connector_has_no_secret_and_targets_bank() -> None:
    """Le JSON du connecteur ne contient aucun secret en clair et cible les 3 tables."""
    cfg = load_connector()["config"]
    assert cfg["database.password"].startswith("${env:")
    assert cfg["database.user"].startswith("${env:")
    assert cfg["plugin.name"] == "pgoutput"
    assert cfg["topic.prefix"] == "bank"
    assert set(cfg["table.include.list"].split(",")) == {
        "public.customers",
        "public.accounts",
        "public.merchants",
    }
