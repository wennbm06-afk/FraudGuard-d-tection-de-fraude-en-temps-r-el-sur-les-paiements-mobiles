"""Boucle de rétroaction : la décision de l'analyste remplace l'étiquette d'origine."""

from __future__ import annotations

import pytest

from fraudguard.ml.feedback import apply_feedback

pytestmark = pytest.mark.spark


def test_analyst_labels_override(spark):
    df = spark.createDataFrame(
        [("t1", 0.0), ("t2", 1.0), ("t3", 0.0)], "transaction_id string, label double"
    )
    labels = spark.createDataFrame(
        [("t1", 1.0), ("t2", 0.0)], "transaction_id string, analyst_label double"
    )
    got = {
        r["transaction_id"]: (r["label"], r["label_source"])
        for r in apply_feedback(df, labels).collect()
    }
    assert got == {"t1": (1.0, "analyste"), "t2": (0.0, "analyste"), "t3": (0.0, "paysim")}
    assert apply_feedback(df, None).where("label_source = 'paysim'").count() == 3
