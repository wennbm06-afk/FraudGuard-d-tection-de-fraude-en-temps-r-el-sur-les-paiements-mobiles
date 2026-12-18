"""Explicabilité : les facteurs dominants reflètent l'écart à la normale pondéré par le modèle."""

from __future__ import annotations

import pytest

from fraudguard.ml.explain import Explainer, add_top_factors

pytestmark = pytest.mark.spark


def test_top_factors(spark):
    explainer = Explainer(
        names=("amount", "tx_count_1h", "is_new_beneficiary"),
        means=(1000.0, 1.0, 0.2),
        stds=(500.0, 1.0, 0.4),
        weights=(0.5, 0.3, 0.2),
    )
    df = spark.createDataFrame(
        [("gros", 9000.0, 1, 1), ("normal", 1000.0, 1, 0)],
        "id string, amount double, tx_count_1h int, is_new_beneficiary int",
    )
    got = {r["id"]: r["top_factors"] for r in add_top_factors(df, explainer, k=2).collect()}
    assert got["gros"] == ["montant élevé", "nouveau bénéficiaire"]
    assert got["normal"] == ["bénéficiaire habituel"]  # seul écart significatif
    assert add_top_factors(df, None).first()["top_factors"] == []
