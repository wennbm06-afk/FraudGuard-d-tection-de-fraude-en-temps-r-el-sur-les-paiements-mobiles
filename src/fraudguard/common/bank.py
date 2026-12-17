"""Accès en lecture à la base bank (référentiel des comptes)."""

from __future__ import annotations

from fraudguard.common.config import Settings


def count_accounts(settings: Settings) -> int:
    """Nombre de comptes : paramètre de la correspondance déterministe PaySim -> compte."""
    import psycopg

    with psycopg.connect(settings.pg_bank_dsn) as conn:
        return conn.execute("SELECT count(*) FROM accounts").fetchone()[0]
