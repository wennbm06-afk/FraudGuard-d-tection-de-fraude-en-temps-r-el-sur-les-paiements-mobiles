"""Paiements de l'application : soldes du message publié dans Kafka selon le type d'opération."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest

from fraudguard.api.services.payments import PaymentIn, publish_payment
from fraudguard.common.config import get_settings
from fraudguard.common.reference import PAYSIM_TYPES


@pytest.mark.parametrize("tx_type", PAYSIM_TYPES)
def test_published_balances_follow_operation_type(tx_type):
    producer = MagicMock()
    body = PaymentIn(type=tx_type, amount=200, name_dest="C1234567", old_balance_orig=1000)
    publish_payment(producer, get_settings(), "ACC-0000001", body)
    msg = json.loads(producer.produce.call_args.kwargs["value"])
    assert msg["type"] == tx_type
    # Un dépôt crédite le compte, toutes les autres opérations le débitent
    assert msg["new_balance_orig"] == (1200 if tx_type == "CASH_IN" else 800)
