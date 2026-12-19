"""Factures à payer des clients (base `bank`) : électricité, eau, internet, téléphonie, assurance.

Chaque compte actif reçoit 1 à 3 factures du mois courant, émises par des marchands de la
base (catégories « factures » et « telecom »). Génération déterministe (graine + mois) :
relancer le script ne crée pas de doublons. Le paiement d'une facture passe par le circuit
normal (Kafka -> couche speed) ; la table n'est pas capturée par Debezium.

    python -m fraudguard.ingestion.generate_bills            # mois courant, idempotent
    python -m fraudguard.ingestion.generate_bills --reset    # régénère les factures du mois
"""

from __future__ import annotations

import argparse
import calendar
import logging
import random
from datetime import date

import psycopg

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging

logger = logging.getLogger(__name__)

DEFAULT_SEED = 42
# service -> (catégorie de marchand émetteur, montant min, montant max) en MAD
SERVICES = {
    "Électricité": ("factures", 120, 1_400),
    "Eau potable": ("factures", 60, 450),
    "Internet fixe": ("telecom", 199, 549),
    "Téléphonie mobile": ("telecom", 49, 399),
    "Assurance habitation": ("factures", 150, 900),
}
STATUSES = ("UNPAID", "PENDING", "PAID")

DDL = """
CREATE TABLE IF NOT EXISTS bills (
    bill_id        TEXT PRIMARY KEY,
    account_id     TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
    merchant_id    TEXT NOT NULL REFERENCES merchants (merchant_id),
    service        TEXT NOT NULL,
    reference      TEXT NOT NULL,
    period         TEXT NOT NULL,
    amount         NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    due_date       DATE NOT NULL,
    status         TEXT NOT NULL DEFAULT 'UNPAID' CHECK (status IN ('UNPAID', 'PENDING', 'PAID')),
    transaction_id TEXT,
    last_decision  TEXT,
    paid_at        TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_bills_account ON bills (account_id, status);
"""

Bill = tuple[str, str, str, str, str, str, float, date]


def build_bills(
    accounts: list[str], billers: dict[str, list[str]], period: date, seed: int = DEFAULT_SEED
) -> list[Bill]:
    """Factures du mois `period` pour chaque compte (déterministe pour une graine et un mois)."""
    rng = random.Random(f"{seed}-{period:%Y-%m}")
    last_day = calendar.monthrange(period.year, period.month)[1]
    services = [s for s, (cat, _, _) in SERVICES.items() if billers.get(cat)]
    rows: list[Bill] = []
    for account in accounts:
        for service in rng.sample(services, k=min(rng.choice((1, 2, 2, 3)), len(services))):
            category, low, high = SERVICES[service]
            merchant = billers[category][rng.randrange(len(billers[category]))]
            n = len(rows) + 1
            rows.append(
                (
                    f"FAC-{period:%Y%m}-{n:07d}",
                    account,
                    merchant,
                    service,
                    f"{rng.randrange(10**9, 10**10)}",
                    f"{period:%Y-%m}",
                    round(rng.uniform(low, high), 2),
                    date(period.year, period.month, rng.randint(min(10, last_day), last_day)),
                )
            )
    return rows


def generate(conn: psycopg.Connection, period: date, seed: int, reset: bool) -> int:
    """Crée la table et charge les factures du mois (sans effet si déjà présentes, sauf reset)."""
    key = f"{period:%Y-%m}"
    with conn.cursor() as cur:
        cur.execute(DDL)
        if reset:
            cur.execute("DELETE FROM bills WHERE period = %s", (key,))
        cur.execute("SELECT count(*) FROM bills WHERE period = %s", (key,))
        already = cur.fetchone()[0]
        if already:
            logger.info(
                "bills contient déjà %d factures pour %s : génération ignorée", already, key
            )
            conn.commit()
            return already
        accounts = [
            r[0]
            for r in cur.execute(
                "SELECT account_id FROM accounts WHERE status = 'ACTIVE' ORDER BY account_id"
            )
        ]
        billers: dict[str, list[str]] = {}
        for merchant_id, category in cur.execute(
            """SELECT merchant_id, category FROM merchants
               WHERE category IN ('factures', 'telecom') ORDER BY merchant_id"""
        ):
            billers.setdefault(category, []).append(merchant_id)
        rows = build_bills(accounts, billers, period, seed)
        with cur.copy(
            """COPY bills (bill_id, account_id, merchant_id, service, reference, period,
                           amount, due_date) FROM STDIN"""
        ) as copy:
            for row in rows:
                copy.write_row(row)
    conn.commit()
    logger.info("bills : %d factures chargées pour %s (%d comptes)", len(rows), key, len(accounts))
    return len(rows)


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--reset", action="store_true", help="régénère les factures du mois")
    args = parser.parse_args(argv)
    with psycopg.connect(get_settings().pg_bank_dsn) as conn:
        generate(conn, date.today().replace(day=1), args.seed, args.reset)


if __name__ == "__main__":
    main()
