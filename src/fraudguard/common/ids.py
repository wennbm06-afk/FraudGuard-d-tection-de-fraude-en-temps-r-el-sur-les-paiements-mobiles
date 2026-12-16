"""Identifiants métier et correspondance déterministe PaySim -> comptes de la base bank."""

from __future__ import annotations

import hashlib


def customer_id(index: int) -> str:
    """Identifiant client à partir d'un index 0-based (ex. CUS-0000001)."""
    return f"CUS-{index + 1:07d}"


def account_id(index: int) -> str:
    """Identifiant de compte à partir d'un index 0-based (ex. ACC-0000001)."""
    return f"ACC-{index + 1:07d}"


def merchant_id(index: int) -> str:
    """Identifiant marchand à partir d'un index 0-based (ex. MER-00001)."""
    return f"MER-{index + 1:05d}"


def paysim_account_index(paysim_name: str, n_accounts: int) -> int:
    """Index de compte associé à un nameOrig PaySim.

    Déterministe et stable d'une exécution à l'autre (SHA-256, pas de hash() Python
    qui est randomisé par processus) : le batch et le producteur obtiennent le même compte.
    """
    if n_accounts <= 0:
        raise ValueError("n_accounts doit être strictement positif")
    digest = hashlib.sha256(paysim_name.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % n_accounts


def paysim_account_id(paysim_name: str, n_accounts: int) -> str:
    """Identifiant de compte (ACC-xxxxxxx) associé à un nameOrig PaySim."""
    return account_id(paysim_account_index(paysim_name, n_accounts))
