"""Tests de l'étape 5 : règles partagées, batch = streaming, pseudonymisation, MERGE CDC."""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common import ids, rules
from fraudguard.common.pii import PII_COLUMNS
from fraudguard.ingestion import paysim_sample
from fraudguard.ingestion.producer import ANOMALY_KINDS, build_message, corrupt
from fraudguard.silver import cdc
from fraudguard.silver import transactions as silver_tx

pytestmark = pytest.mark.spark

SALT = "sel-de-test"
N_ACCOUNTS = 1_000
CLEAR_ID_COLUMNS = {"account_id", "name_orig", "name_dest", "customer_id"}


def _messages(n: int, seed: int = 5) -> list[dict]:
    rng = random.Random(seed)
    rows = paysim_sample.generate_rows(n, seed=seed)
    header = paysim_sample.HEADER
    now = datetime(2026, 12, 1, tzinfo=UTC)
    return [build_message(dict(zip(header, r, strict=True)), N_ACCOUNTS, rng, now) for r in rows]


def _bronze_kafka(spark: SparkSession, messages: list[dict]) -> DataFrame:
    """DataFrame au format bronze/transactions_raw (valeur JSON brute)."""
    rows = [(json.dumps(m), "kafka_transactions") for m in messages]
    return spark.createDataFrame(rows, "value string, _source string")


def _paths(tmp_path: Path) -> silver_tx.SilverPaths:
    return silver_tx.SilverPaths(
        transactions=str(tmp_path / "silver" / "transactions"),
        quarantine=str(tmp_path / "silver" / "quarantine"),
        id_map=str(tmp_path / "silver_restricted" / "id_map"),
    )


def test_spark_account_mapping_equals_python(spark: SparkSession) -> None:
    """La correspondance PaySim -> compte en Spark (batch) = celle du producteur (Python)."""
    names = [f"C{i * 7919}" for i in range(300)] + ["C1231006815", "C840083671"]
    df = spark.createDataFrame([(n,) for n in names], "name string")
    got = {
        r["name"]: r["acc"]
        for r in df.select(
            "name", rules.account_id_expr(F.col("name"), 120_056).alias("acc")
        ).collect()
    }
    assert got == {n: ids.paysim_account_id(n, 120_056) for n in names}


def test_each_anomaly_is_quarantined_with_reason(spark: SparkSession) -> None:
    """Chaque anomalie injectée par le producteur est rejetée avec le bon motif."""
    good = _messages(20)
    expected = {
        "negative_amount": "invalid_amount",
        "unknown_type": "invalid_type",
        "missing_id": "missing_transaction_id",
        "bad_timestamp": "invalid_event_ts",
    }
    bad = [corrupt(good[i], kind) for i, kind in enumerate(expected)]
    dup = [good[10], good[10]]  # doublon exact
    df = rules.parse_kafka_transactions(_bronze_kafka(spark, good[4:] + bad + dup))
    valid, rejected = rules.transform_transactions(df)
    reasons = sorted(r["_rejection_reason"] for r in rejected.collect())
    assert reasons == sorted(expected.values())
    assert valid.count() == len(good) - 4  # doublons fusionnés, rejets exclus
    assert valid.select("transaction_id").distinct().count() == valid.count()
    assert set(ANOMALY_KINDS) == set(expected) | {"duplicate"}


def test_batch_and_stream_call_the_same_functions(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preuve de la règle d'or : le batch et le micro-batch streaming passent par
    rules.transform_transactions, et produisent les mêmes lignes Silver pour la même entrée."""
    calls: list[str] = []
    original = rules.transform_transactions

    def spy(df: DataFrame):
        calls.append(df.count())
        return original(df)

    monkeypatch.setattr(rules, "transform_transactions", spy)
    bronze = _bronze_kafka(spark, _messages(200))

    batch_paths = _paths(tmp_path / "batch")
    silver_tx.run_batch(spark, rules.parse_kafka_transactions(bronze), batch_paths, SALT)
    stream_paths = _paths(tmp_path / "stream")
    silver_tx.make_microbatch_handler(spark, stream_paths, SALT)(bronze, 0)

    assert len(calls) == 2  # un appel par chemin, aucune autre implémentation

    def rows(path: str) -> set[tuple]:
        df = spark.read.format("delta").load(path).drop("_silver_ts")
        return {tuple(r) for r in df.select(sorted(df.columns)).collect()}

    assert rows(batch_paths.transactions) == rows(stream_paths.transactions)


def test_stream_merge_deduplicates_across_microbatches(spark: SparkSession, tmp_path: Path) -> None:
    """Un message rejoué dans un micro-batch suivant n'est pas inséré deux fois (MERGE)."""
    msgs = _messages(50)
    paths = _paths(tmp_path)
    handler = silver_tx.make_microbatch_handler(spark, paths, SALT)
    handler(_bronze_kafka(spark, msgs[:30]), 0)
    handler(_bronze_kafka(spark, msgs[20:]), 1)  # 10 messages déjà vus
    assert spark.read.format("delta").load(paths.transactions).count() == 50


def test_no_clear_identifier_in_silver(spark: SparkSession, tmp_path: Path) -> None:
    """Silver (transactions et quarantaine) ne contient aucun identifiant ni PII en clair ;
    la correspondance n'existe que dans silver_restricted/."""
    msgs = _messages(30)
    msgs.append(corrupt(msgs[0], "negative_amount"))
    paths = _paths(tmp_path)
    silver_tx.run_batch(
        spark, rules.parse_kafka_transactions(_bronze_kafka(spark, msgs)), paths, SALT
    )
    clear_values = {m["account_id"] for m in msgs} | {m["name_orig"] for m in msgs}
    for path in (paths.transactions, paths.quarantine):
        df = spark.read.format("delta").load(path)
        assert not (set(df.columns) & (CLEAR_ID_COLUMNS | PII_COLUMNS))
        values = {str(v) for r in df.collect() for v in r}
        assert not (values & clear_values)
    id_map = spark.read.format("delta").load(paths.id_map)
    acc = msgs[1]["account_id"]
    key = id_map.where((F.col("id_kind") == "account") & (F.col("clear_id") == acc)).first()
    tx = spark.read.format("delta").load(paths.transactions)
    assert tx.where(F.col("account_key") == key["pseudo_key"]).count() >= 1


def test_paysim_history_is_deterministic(spark: SparkSession, tmp_path: Path) -> None:
    """Historique PaySim : identifiants et horodatages stables d'un recalcul à l'autre."""
    path = tmp_path / "p.csv"
    paysim_sample.write_csv(path, paysim_sample.generate_rows(300, seed=9))
    raw = (
        spark.read.option("header", "true")
        .schema(
            "step int, type string, amount double, nameOrig string, oldbalanceOrg double, "
            "newbalanceOrig double, nameDest string, oldbalanceDest double, "
            "newbalanceDest double, isFraud int, isFlaggedFraud int"
        )
        .csv(str(path))
        .withColumn("_source", F.lit("paysim_csv"))
    )
    a = rules.paysim_to_transactions(raw, N_ACCOUNTS, "2026-11-01T00:00:00Z")
    b = rules.paysim_to_transactions(raw, N_ACCOUNTS, "2026-11-01T00:00:00Z")
    assert {tuple(r) for r in a.collect()} == {tuple(r) for r in b.collect()}
    first = a.where("step = 1").first()
    if first is not None:
        assert first["event_ts"] == "2026-11-01T00:00:00.000Z"
    assert a.where(~F.col("transaction_id").startswith("ps-")).count() == 0


# -------------------------------------------------------------------- CDC
def _cdc_event(op: str, before: dict | None, after: dict | None, offset: int) -> tuple:
    value = {"before": before, "after": after, "op": op, "ts_ms": 1_700_000_000_000 + offset}
    return (json.dumps(value), offset)


def _customer(cid: str, region: str) -> dict:
    return {
        "customer_id": cid,
        "first_name": "Amina",
        "last_name": "Alaoui",
        "phone": "+212600000000",
        "email": "amina@example.ma",
        "cin": "AB123456",
        "region": region,
        "segment": "particulier",
        "opened_at": 19327,
        "updated_at": "2026-12-16T15:00:00Z",
    }


def test_cdc_merge_applies_c_u_d_and_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    """MERGE CDC : dernière version par clé, suppression, rejeu sans effet, aucune PII."""
    table = next(t for t in cdc.CDC_TABLES if t.name == "customers")
    path = str(tmp_path / "silver_customers")
    a1, a2 = _customer("CUS-1", "Fès-Meknès"), _customer("CUS-1", "Souss-Massa")
    b1 = _customer("CUS-2", "Marrakech-Safi")
    events = [
        _cdc_event("r", None, a1, 0),
        _cdc_event("r", None, b1, 1),
        _cdc_event("u", a1, a2, 2),
        _cdc_event("d", b1, None, 3),
    ]
    bronze = spark.createDataFrame(events, "value string, offset long")

    def apply() -> list:
        rows = cdc.latest_rows(bronze, table)
        cdc.apply_changes(spark, table.project(rows, SALT), table, path)
        return spark.read.format("delta").load(path).collect()

    # Premier passage : création à partir des derniers événements (CUS-2 supprimé)
    result = apply()
    assert [r["region"] for r in result] == ["Souss-Massa"]
    assert apply() == result  # rejeu idempotent
    df = spark.read.format("delta").load(path)
    assert not (set(df.columns) & (PII_COLUMNS | {"customer_id"}))
    assert str(df.first()["opened_at"]) == "2022-12-01"
