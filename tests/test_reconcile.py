"""Étape 8 : règle de réconciliation speed / batch (MERGE) et KPI."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from fraudguard.gold.kpi import compute_kpi
from fraudguard.ml.scoring import SCORE_COLUMNS, merge_scores

pytestmark = pytest.mark.spark

SCHEMA = (
    "transaction_id string, account_key string, dest_key string, event_ts timestamp, "
    "event_date date, type string, amount double, channel string, location string, "
    "is_fraud int, score double, "
    "prediction int, decision string, decision_reason string, rule_hits array<string>, "
    "top_factors array<string>, "
    "score_source string, model_version string, scored_ts timestamp"
)
SCHEMA_FIELDS = [f.strip().split(" ")[0] for f in SCHEMA.split(",")]
TS = datetime(2026, 11, 2, 10, 0, 0)


def _row(tx: str, score: float, source: str, version: str = "1") -> tuple:
    decision = "BLOCK" if score >= 0.5 else "APPROVE"
    return (
        tx, "k", "d", TS, TS.date(), "TRANSFER", 100.0, "app", "Casablanca-Settat", 1, score,
        int(score >= 0.5), decision, "score du modèle", [], [], source, version,
        datetime(2026, 11, 2, 10, 0, 3),
    )  # fmt: skip


def _scores(spark, path):
    return {
        r["transaction_id"]: (r["score_source"], r["score"])
        for r in spark.read.format("delta").load(path).collect()
    }


def test_batch_replaces_speed_and_speed_never_overwrites_batch(spark, tmp_path):
    path = str(tmp_path / "fraud_scores")
    speed = spark.createDataFrame([_row("t1", 0.9, "speed"), _row("t2", 0.2, "speed")], SCHEMA)
    merge_scores(spark, speed, path)
    assert _scores(spark, path) == {"t1": ("speed", 0.9), "t2": ("speed", 0.2)}

    batch = spark.createDataFrame([_row("t1", 0.7, "batch", "2")], SCHEMA)
    merge_scores(spark, batch, path)
    assert _scores(spark, path)["t1"] == ("batch", 0.7)

    late_speed = spark.createDataFrame([_row("t1", 0.1, "speed"), _row("t3", 0.6, "speed")], SCHEMA)
    merge_scores(spark, late_speed, path, dates={TS.date()})
    got = _scores(spark, path)
    assert got["t1"] == ("batch", 0.7)  # le batch fait foi
    assert got["t3"] == ("speed", 0.6)  # nouvelle transaction insérée
    assert spark.read.format("delta").load(path).count() == 3  # pas de doublon


def test_merge_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "fraud_scores")
    batch = spark.createDataFrame([_row("t1", 0.7, "batch")], SCHEMA)
    merge_scores(spark, batch, path)
    merge_scores(spark, batch, path)
    assert spark.read.format("delta").load(path).count() == 1


def test_batch_purges_only_orphan_batch_scores_of_closed_periods(spark, tmp_path):
    path = str(tmp_path / "fraud_scores")
    initial = [_row("t1", 0.7, "batch"), _row("ancien", 0.9, "batch"), _row("app", 0.2, "speed")]
    merge_scores(spark, spark.createDataFrame(initial, SCHEMA), path)
    batch = spark.createDataFrame([_row("t1", 0.6, "batch", "2")], SCHEMA)

    merge_scores(spark, batch, path, orphans_before=date(2026, 11, 2))  # période non clôturée
    assert set(_scores(spark, path)) == {"t1", "ancien", "app"}

    merge_scores(spark, batch, path, orphans_before=date(2026, 11, 3))
    assert _scores(spark, path) == {"t1": ("batch", 0.6), "app": ("speed", 0.2)}


def test_kpi(spark):
    rows = [
        _row("t1", 0.9, "speed"),  # vrai positif
        _row("t2", 0.1, "batch"),  # fraude manquée
    ]
    legit = list(_row("t3", 0.8, "batch"))
    legit[SCHEMA_FIELDS.index("is_fraud")] = 0  # faux positif
    df = spark.createDataFrame([*rows, tuple(legit)], SCHEMA).select(*SCORE_COLUMNS)
    k = compute_kpi(df).first()
    assert k["nb_transactions"] == 3 and k["nb_frauds"] == 2
    assert k["frauds_detected"] == 1 and k["false_positives"] == 1
    assert k["detection_rate"] == 0.5 and k["precision"] == 0.5
    assert k["latency_p50_s"] == 3.0
    assert k["nb_blocked"] == 2 and k["nb_review"] == 0
