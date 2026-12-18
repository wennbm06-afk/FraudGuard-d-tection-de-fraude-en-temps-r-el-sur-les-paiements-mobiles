"""RGPD : la clé recalculée en Python pour l'effacement est identique à celle de Spark."""

from __future__ import annotations

import pytest

from fraudguard.common.pii import hash_id
from fraudguard.governance.erase_customer import pseudo_key

pytestmark = pytest.mark.spark


def test_python_key_matches_spark_key(spark):
    df = spark.createDataFrame([("ACC-0000042",), ("CUS-0000007",)], "id string")
    spark_keys = [r[0] for r in df.select(hash_id("id", "sel-test")).collect()]
    assert spark_keys == [
        pseudo_key("ACC-0000042", "sel-test"),
        pseudo_key("CUS-0000007", "sel-test"),
    ]
