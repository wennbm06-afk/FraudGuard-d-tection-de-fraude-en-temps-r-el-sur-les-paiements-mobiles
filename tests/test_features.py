"""Étape 6 : les features fenêtrées batch et streaming donnent le même résultat."""

from __future__ import annotations

from datetime import datetime, timedelta

import numpy as np
import pytest
from pyspark.sql import functions as F

from fraudguard.common.features import (
    add_window_features,
    add_window_features_streaming,
    pair_index,
    sample_accounts,
)
from fraudguard.speed.state import BeneficiaryIndex, RecentTransactions

pytestmark = pytest.mark.spark

T0 = datetime(2026, 11, 1, 0, 0, 0)


def _rows():
    """Deux comptes, des transactions espacées de 10 à 50 minutes, bénéficiaires répétés."""
    rows = []
    minutes = [0, 10, 25, 50, 70, 95, 130, 140, 200, 215]
    for acc in ("a", "b"):
        for i, m in enumerate(minutes):
            rows.append(
                (f"{acc}-{i}", T0 + timedelta(minutes=m), acc, f"d{i % 3}", float(100 * (i + 1)))
            )
    return rows


def test_batch_equals_streaming(spark):
    df = spark.createDataFrame(
        _rows(),
        "transaction_id string, event_ts timestamp, account_key string, "
        "dest_key string, amount double",
    )
    expected = {
        r["transaction_id"]: (r["tx_count_1h"], r["tx_amount_1h"], r["is_new_beneficiary"])
        for r in add_window_features(df).collect()
    }
    cut = T0 + timedelta(minutes=120)
    before = df.where(F.col("event_ts") < F.lit(cut))
    batch = df.where(F.col("event_ts") >= F.lit(cut))
    # État en mémoire de la couche speed ; df entier : les lignes du micro-batch sont ignorées
    pairs = pair_index(df).toPandas()
    index = BeneficiaryIndex(pairs["pair"].to_numpy(), pairs["ms"].to_numpy())
    rows = batch.collect()
    keyed = batch.select(
        "account_key",
        "dest_key",
        F.xxhash64("account_key", "dest_key").alias("pair"),
        (F.col("event_ts").cast("double") * 1000).cast("long").alias("ms"),
    ).collect()
    start = min(r["ms"] for r in keyed)
    known = {(r["account_key"], r["dest_key"]) for r in keyed if index.seen(r["pair"], start)}
    seen = spark.createDataFrame(sorted(known), "account_key string, dest_key string")
    history = spark.createDataFrame(RecentTransactions(before.collect()).before(rows), df.schema)
    got = {
        r["transaction_id"]: (r["tx_count_1h"], r["tx_amount_1h"], r["is_new_beneficiary"])
        for r in add_window_features_streaming(batch, history, seen).collect()
    }
    assert got, "le micro-batch ne doit pas être vide"
    for tx_id, values in got.items():
        assert values == expected[tx_id], tx_id


def test_window_excludes_current_row(spark):
    df = spark.createDataFrame(
        [("t1", T0, "a", "d", 10.0), ("t2", T0 + timedelta(minutes=30), "a", "d", 20.0)],
        "transaction_id string, event_ts timestamp, account_key string, "
        "dest_key string, amount double",
    )
    out = {r["transaction_id"]: r for r in add_window_features(df).collect()}
    assert out["t1"]["tx_count_1h"] == 0 and out["t1"]["is_new_beneficiary"] == 1
    assert out["t2"]["tx_count_1h"] == 1 and out["t2"]["tx_amount_1h"] == 10.0
    assert out["t2"]["is_new_beneficiary"] == 0


def test_sample_accounts_keeps_whole_history(spark):
    rows = [(f"c{a}", i) for a in range(200) for i in range(3)]
    df = spark.createDataFrame(rows, "account_key string, n int")
    kept = {
        r["account_key"]: r["count"]
        for r in sample_accounts(df, 0.2, keep=["c7"]).groupBy("account_key").count().collect()
    }
    assert "c7" in kept and 20 <= len(kept) <= 65
    assert set(kept.values()) == {3}  # historique complet de chaque compte gardé
    assert sample_accounts(df, 1.0).count() == len(rows)


def test_beneficiary_index_is_strict_and_learns():
    index = BeneficiaryIndex(np.array([5, 5, 9]), np.array([300, 100, 200]))
    assert index.seen(5, 101) and not index.seen(5, 100)  # premier envoi à 100, strict
    assert not index.seen(7, 10_000)
    index.add(7, 400)
    assert index.seen(7, 401) and not index.seen(7, 400)


def test_local_table_change_sans_refaire_le_plan(spark):
    """Même plan, contenu remplacé : valeurs exactes (dates comprises), rien n'est gardé."""
    from fraudguard.speed.state import LocalTable

    source = spark.sql(
        "SELECT 'a' id, 1234.56D amount, CAST(NULL AS DOUBLE) vide, true ok, 7 n, "
        "TIMESTAMP'2026-12-20 23:59:59.123456' ts, DATE'2026-12-20' d "
        "UNION ALL SELECT 'b', 2D, 1D, false, 8, TIMESTAMP'2026-12-21 00:00:00', DATE'2026-12-21'"
    ).orderBy("id")
    first, second = source.collect()
    table = LocalTable(spark, "test", source.schema)
    plan = table.frame.groupBy("id", "amount", "vide", "ok", "n", "ts", "d").count().drop("count")
    for rows in ([first], [second], [], [first, second]):
        table.fill(rows)
        assert sorted(plan.select("*").collect()) == sorted(rows)
