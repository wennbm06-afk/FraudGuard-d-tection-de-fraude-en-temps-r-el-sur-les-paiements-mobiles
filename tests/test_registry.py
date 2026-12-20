"""Étape 7 : promotion du champion (sans serveur MLflow)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from fraudguard.ml.registry import promote_if_better


class FakeClient:
    """Registry minimal : champion en version 1, AUC-PR enregistrée 0,60."""

    def __init__(self) -> None:
        self.alias: str | None = None

    def get_model_version_by_alias(self, name: str, alias: str) -> SimpleNamespace:
        return SimpleNamespace(version="1", run_id="r1")

    def get_run(self, run_id: str) -> SimpleNamespace:
        return SimpleNamespace(data=SimpleNamespace(metrics={"auc_pr": 0.60}))

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self.alias = version


@pytest.mark.parametrize(
    ("current", "promoted"),
    [
        (None, False),  # repli : métrique enregistrée (0,60)
        (0.10, True),  # champion réévalué, moins bon sur ce jeu de test
        (0.55, False),
    ],
)
def test_promotion_uses_champion_metric_on_same_test_set(current, promoted):
    client = FakeClient()
    assert promote_if_better(client, "2", 0.50, current_metric=current) is promoted
    assert client.alias == ("2" if promoted else None)
