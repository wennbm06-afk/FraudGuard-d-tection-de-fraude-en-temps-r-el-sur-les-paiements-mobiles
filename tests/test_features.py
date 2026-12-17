"""Étape 6 : les features fenêtrées batch et streaming donnent le même résultat."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from fraudguard.common.features import (
    add_window_features,
    add_window_features_streaming,
    recent_history,
)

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
    history = recent_history(before, batch)
    seen = before.join(history.select("transaction_id"), "transaction_id", "left_anti")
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
