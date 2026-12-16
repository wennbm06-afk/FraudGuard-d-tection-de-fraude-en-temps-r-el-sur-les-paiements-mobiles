"""Tests de l'étape 3 : construction des messages, anomalies, cadence et schémas (sans Kafka)."""

from __future__ import annotations

import json
import random
import re
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from fraudguard.common import ids
from fraudguard.common.schemas import TRANSACTION_SCHEMA
from fraudguard.ingestion import paysim_sample
from fraudguard.ingestion.producer import RateLimiter, build_message, corrupt, iter_paysim

JSON_SCHEMA = Path(__file__).resolve().parents[1] / "docs" / "schemas" / "transaction.schema.json"

ROW = {
    "step": 650,
    "type": "TRANSFER",
    "amount": 181.0,
    "nameOrig": "C1305486145",
    "oldbalanceOrg": 181.0,
    "newbalanceOrig": 0.0,
    "nameDest": "C553264065",
    "oldbalanceDest": 0.0,
    "newbalanceDest": 0.0,
    "isFraud": 1,
    "isFlaggedFraud": 0,
}


def _message(seed: int = 1) -> dict:
    return build_message(ROW, 120_056, random.Random(seed), datetime(2026, 1, 1, tzinfo=UTC))


def test_message_matches_spark_schema() -> None:
    """Le message contient exactement les champs du StructType partagé."""
    assert list(_message()) == TRANSACTION_SCHEMA.fieldNames()


def test_json_schema_mirrors_spark_schema() -> None:
    """docs/schemas/transaction.schema.json et schemas.py décrivent les mêmes champs."""
    doc = json.loads(JSON_SCHEMA.read_text(encoding="utf-8"))
    assert list(doc["properties"]) == TRANSACTION_SCHEMA.fieldNames()


def test_message_enrichment() -> None:
    """Enrichissement : UUID, horodatage ISO UTC, compte déterministe, renommage snake_case."""
    msg = _message()
    assert re.fullmatch(r"[0-9a-f-]{36}", msg["transaction_id"])
    assert msg["event_ts"] == "2026-01-01T00:00:00.000Z"
    assert msg["account_id"] == ids.paysim_account_id("C1305486145", 120_056)
    assert msg["old_balance_orig"] == 181.0
    assert msg["is_fraud"] == 1
    json.dumps(msg)  # sérialisable
    # Déterministe pour une graine donnée, différent sinon
    assert _message(1) == _message(1)
    assert _message(1)["transaction_id"] != _message(2)["transaction_id"]


@pytest.mark.parametrize(
    ("kind", "field", "check"),
    [
        ("negative_amount", "amount", lambda v: v < 0),
        ("unknown_type", "type", lambda v: v == "UNKNOWN"),
        ("missing_id", "transaction_id", lambda v: v is None),
        ("bad_timestamp", "event_ts", lambda v: v == "not-a-timestamp"),
    ],
)
def test_corrupt(kind: str, field: str, check) -> None:
    """Chaque anomalie altère le bon champ sans modifier le message d'origine."""
    msg = _message()
    bad = corrupt(msg, kind)
    assert check(bad[field])
    assert not check(msg[field])


def test_rate_limiter() -> None:
    """Le limiteur tient le débit demandé (200 msg/s => environ 0,5 s pour 100 messages)."""
    limiter = RateLimiter(200)
    t0 = time.perf_counter()
    for _ in range(100):
        limiter.wait()
    assert 0.45 <= time.perf_counter() - t0 <= 0.8


def test_iter_paysim_respects_cutoff(tmp_path: Path) -> None:
    """Seuls les steps >= coupure sont rejoués."""
    path = tmp_path / "sample.csv"
    paysim_sample.write_csv(path, paysim_sample.generate_rows(3_000, seed=3))
    rows = list(iter_paysim(path, from_step=601, chunksize=500))
    assert rows
    assert all(r["step"] >= 601 for r in rows)
    assert set(rows[0]) == set(paysim_sample.HEADER)
