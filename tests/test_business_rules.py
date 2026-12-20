"""Règles métier : déclenchement, paramétrage, désactivation et décision finale."""

from __future__ import annotations

from dataclasses import replace

import pytest

from fraudguard.common.business_rules import DEFAULT_RULES, apply_rules

pytestmark = pytest.mark.spark

COLS = (
    "transaction_id string, type string, amount double, amount_to_limit double, "
    "account_status string, tx_count_1h long, is_new_beneficiary int, old_balance_orig double, "
    "hour_of_day int, customer_tenure_days int, score double"
)
NORMAL = ("PAYMENT", 500.0, 0.05, "ACTIVE", 0, 0, 10000.0, 14, 900, 0.01)


def _decide(spark, rows, rules=DEFAULT_RULES, threshold=0.8):
    df = spark.createDataFrame([(f"t{i}", *r) for i, r in enumerate(rows)], COLS)
    return {
        r["transaction_id"]: (r["decision"], sorted(r["rule_hits"]), r["decision_reason"])
        for r in apply_rules(df, rules, threshold).collect()
    }


def test_each_rule_triggers(spark):
    rows = [
        NORMAL,
        ("PAYMENT", 9000.0, 1.8, "ACTIVE", 0, 0, 90000.0, 14, 900, 0.01),  # R01 plafond
        ("PAYMENT", 100.0, 0.01, "BLOCKED", 0, 0, 9000.0, 14, 900, 0.01),  # R02 compte bloqué
        ("TRANSFER", 600000.0, 0.5, "ACTIVE", 0, 0, 900000.0, 14, 900, 0.01),  # R03
        ("PAYMENT", 100.0, 0.01, "ACTIVE", 7, 0, 9000.0, 14, 900, 0.01),  # R04 vélocité
        ("PAYMENT", 600000.0, 0.5, "ACTIVE", 0, 1, 900000.0, 14, 900, 0.01),  # R05
        ("CASH_OUT", 50000.0, 0.5, "ACTIVE", 0, 0, 50000.0, 14, 900, 0.01),  # R06 vidage
        ("CASH_OUT", 30000.0, 0.5, "ACTIVE", 0, 0, 900000.0, 3, 900, 0.01),  # R07 nuit
        ("PAYMENT", 30000.0, 0.5, "ACTIVE", 0, 0, 900000.0, 14, 10, 0.01),  # R08 client récent
    ]
    got = _decide(spark, rows)
    assert got["t0"] == ("APPROVE", [], "aucun signal")
    assert got["t1"][0] == "BLOCK" and "R01_PLAFOND" in got["t1"][1]
    assert got["t2"][0] == "BLOCK" and got["t2"][1] == ["R02_COMPTE_BLOQUE"]
    assert got["t3"][0] == "REVIEW" and "R03_MONTANT_ELEVE" in got["t3"][1]
    assert got["t4"] == ("REVIEW", ["R04_VELOCITE"], "règle de vérification")
    assert "R05_NOUVEAU_BENEFICIAIRE" in got["t5"][1]
    assert "R06_VIDAGE_COMPTE" in got["t6"][1]
    assert got["t7"][1] == ["R07_HORAIRE_NOCTURNE"]
    assert got["t8"][1] == ["R08_NOUVEAU_CLIENT"]


def test_rules_ignore_deposits_and_amounts_above_balance(spark):
    rows = [
        ("CASH_IN", 9000.0, 1.8, "ACTIVE", 0, 1, 100.0, 14, 900, 0.01),  # dépôt : pas de plafond
        ("CASH_OUT", 50000.0, 0.5, "ACTIVE", 0, 0, 200.0, 14, 900, 0.01),  # > solde : pas un vidage
    ]
    assert {d[0] for d in _decide(spark, rows).values()} == {"APPROVE"}


def test_limit_rule_skips_paysim_history(spark):
    df = spark.createDataFrame(
        [("app", None, "PAYMENT", 9000.0, 1.8, 0.01), ("paysim", 5, "PAYMENT", 9000.0, 1.8, 0.01)],
        "transaction_id string, step int, type string, amount double, "
        "amount_to_limit double, score double",
    )
    got = {
        r["transaction_id"]: r["decision"] for r in apply_rules(df, DEFAULT_RULES, 0.8).collect()
    }
    assert got == {"app": "BLOCK", "paysim": "APPROVE"}


def test_model_score_drives_decision(spark):
    high = (*NORMAL[:-1], 0.95)
    vigilance = (*NORMAL[:-1], 0.5)
    got = _decide(spark, [high, vigilance])
    assert got["t0"] == ("BLOCK", [], "score du modèle")
    assert got["t1"] == ("REVIEW", [], "score de vigilance")


def test_disabled_rule_and_new_parameters(spark):
    row = ("PAYMENT", 100.0, 0.01, "ACTIVE", 7, 0, 9000.0, 14, 900, 0.01)
    disabled = [replace(r, enabled=False) if r.code == "R04_VELOCITE" else r for r in DEFAULT_RULES]
    assert _decide(spark, [row], disabled)["t0"][0] == "APPROVE"
    stricter = [
        replace(r, params={"max_tx_1h": 10}) if r.code == "R04_VELOCITE" else r
        for r in DEFAULT_RULES
    ]
    assert _decide(spark, [row], stricter)["t0"][0] == "APPROVE"


def test_missing_columns_do_not_fail(spark):
    df = spark.createDataFrame(
        [("t", "PAYMENT", 10.0, 0.1)],
        "transaction_id string, type string, amount double, score double",
    )
    assert apply_rules(df, DEFAULT_RULES, 0.8).first()["decision"] == "APPROVE"


def test_watchlists(spark):
    from fraudguard.common.business_rules import Watchlists

    cols = (
        "transaction_id string, account_key string, dest_key string, type string, "
        "amount double, score double"
    )
    df = spark.createDataFrame(
        [
            ("t0", "acc-noir", "d1", "PAYMENT", 10.0, 0.01),  # émetteur en liste noire
            ("t1", "a", "dest-noir", "PAYMENT", 10.0, 0.01),  # bénéficiaire en liste noire
            ("t2", "a", "dest-confiance", "TRANSFER", 600000.0, 0.01),  # R03 neutralisée
            ("t3", "a", "dest-confiance", "TRANSFER", 600000.0, 0.99),  # score >= seuil : bloqué
        ],
        cols,
    )
    lists = Watchlists(
        black_accounts=frozenset({"acc-noir"}),
        black_beneficiaries=frozenset({"dest-noir"}),
        white_beneficiaries=frozenset({"dest-confiance"}),
    )
    got = {
        r["transaction_id"]: r for r in apply_rules(df, DEFAULT_RULES, 0.8, lists=lists).collect()
    }
    assert got["t0"]["decision"] == "BLOCK" and "R09_LISTE_NOIRE" in got["t0"]["rule_hits"]
    assert got["t1"]["decision"] == "BLOCK"
    assert got["t2"]["decision"] == "APPROVE" and "W01_LISTE_BLANCHE" in got["t2"]["rule_hits"]
    assert got["t2"]["decision_reason"] == "bénéficiaire de confiance"
    assert got["t3"]["decision"] == "BLOCK"
