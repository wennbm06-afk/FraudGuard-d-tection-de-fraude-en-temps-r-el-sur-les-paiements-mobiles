"""Génère la base `bank` (source CDC) : clients, comptes, marchands et correspondance PaySim.

Exemples :
    python -m fraudguard.ingestion.generate_customers            # génération initiale idempotente
    python -m fraudguard.ingestion.generate_customers --reset    # régénère tout
    python -m fraudguard.ingestion.generate_customers --updates --count 20 --interval 1
"""

from __future__ import annotations

import argparse
import logging
import random
import time
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import psycopg
from faker import Faker

from fraudguard.common import ids
from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging

logger = logging.getLogger(__name__)

DEFAULT_SEED = 42
DEFAULT_CUSTOMERS = 100_000
DEFAULT_MERCHANTS = 5_000
DEFAULT_PAYSIM_CSV = Path("data/raw/PS_20174392719_1491204439457_log.csv")

# Les 12 régions administratives du Maroc (cadre loi 09-08 / CNDP).
REGIONS = [
    "Tanger-Tétouan-Al Hoceïma",
    "L'Oriental",
    "Fès-Meknès",
    "Rabat-Salé-Kénitra",
    "Béni Mellal-Khénifra",
    "Casablanca-Settat",
    "Marrakech-Safi",
    "Drâa-Tafilalet",
    "Souss-Massa",
    "Guelmim-Oued Noun",
    "Laâyoune-Sakia El Hamra",
    "Dakhla-Oued Ed-Dahab",
]
# Poids approximatifs (population) : Casablanca-Settat et Rabat-Salé-Kénitra dominent.
REGION_WEIGHTS = [10, 7, 12, 14, 7, 20, 13, 5, 8, 1.5, 1.5, 1]

SEGMENTS = {  # segment -> (poids, plafond journalier min, max) en MAD
    "etudiant": (15, 1_000, 5_000),
    "particulier": (60, 5_000, 30_000),
    "premium": (15, 30_000, 150_000),
    "professionnel": (10, 20_000, 300_000),
}
ACCOUNT_STATUSES = ["ACTIVE", "BLOCKED", "CLOSED"]
MERCHANT_CATEGORIES = [
    "alimentation",
    "telecom",
    "transport",
    "carburant",
    "restauration",
    "e-commerce",
    "sante",
    "education",
    "factures",
    "loisirs",
]
REFERENCE_DATE = date(2024, 1, 1)  # fixe : rend les dates d'ouverture reproductibles

DDL = """
CREATE TABLE IF NOT EXISTS customers (
    customer_id  TEXT PRIMARY KEY,
    first_name   TEXT NOT NULL,
    last_name    TEXT NOT NULL,
    phone        TEXT NOT NULL,
    email        TEXT NOT NULL,
    cin          TEXT NOT NULL UNIQUE,
    region       TEXT NOT NULL,
    segment      TEXT NOT NULL,
    opened_at    DATE NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS accounts (
    account_id   TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL REFERENCES customers (customer_id) ON DELETE CASCADE,
    daily_limit  NUMERIC(12, 2) NOT NULL CHECK (daily_limit >= 0),
    status       TEXT NOT NULL CHECK (status IN ('ACTIVE', 'BLOCKED', 'CLOSED')),
    opened_at    DATE NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS merchants (
    merchant_id  TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    category     TEXT NOT NULL,
    region       TEXT NOT NULL,
    created_at   DATE NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Correspondance PaySim nameOrig -> compte (hors CDC : référentiel statique, réservé au batch).
CREATE TABLE IF NOT EXISTS paysim_account_map (
    paysim_name  TEXT PRIMARY KEY,
    account_id   TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_accounts_customer ON accounts (customer_id);
-- Image complète des lignes dans les événements CDC (champ "before" des updates/deletes).
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE accounts REPLICA IDENTITY FULL;
ALTER TABLE merchants REPLICA IDENTITY FULL;
"""

Customer = tuple[str, str, str, str, str, str, str, str, date]
Account = tuple[str, str, float, str, date]
Merchant = tuple[str, str, str, str, date]


def _moroccan_cin(rng: random.Random) -> str:
    """Numéro de CIN fictif au format marocain : 1 ou 2 lettres + 5 ou 6 chiffres."""
    letters = "".join(rng.choices("ABCDEFGHIJKLMNOPQRSTUVWXYZ", k=rng.choice([1, 2])))
    return f"{letters}{rng.randint(10_000, 999_999)}"


def _moroccan_mobile(rng: random.Random) -> str:
    """Numéro de mobile fictif au format marocain (+212 6/7 xx xx xx xx)."""
    return f"+212{rng.choice('67')}{rng.randint(0, 99_999_999):08d}"


def build_customers(n: int, seed: int = DEFAULT_SEED) -> list[Customer]:
    """Clients fictifs, déterministes pour une graine donnée (CIN uniques)."""
    fake = Faker("fr_FR")
    fake.seed_instance(seed)
    rng = random.Random(seed)
    segments = list(SEGMENTS)
    seg_weights = [SEGMENTS[s][0] for s in segments]
    seen_cin: set[str] = set()
    rows: list[Customer] = []
    for i in range(n):
        first, last = fake.first_name(), fake.last_name()
        cin = _moroccan_cin(rng)
        while cin in seen_cin:
            cin = _moroccan_cin(rng)
        seen_cin.add(cin)
        email = f"{first}.{last}.{i + 1}@{fake.free_email_domain()}".lower().replace(" ", "")
        rows.append(
            (
                ids.customer_id(i),
                first,
                last,
                _moroccan_mobile(rng),
                email,
                cin,
                rng.choices(REGIONS, weights=REGION_WEIGHTS)[0],
                rng.choices(segments, weights=seg_weights)[0],
                REFERENCE_DATE - timedelta(days=rng.randint(30, 15 * 365)),
            )
        )
    return rows


def build_accounts(customers: list[Customer], seed: int = DEFAULT_SEED) -> list[Account]:
    """Un compte par client, plus un second compte pour environ 20 % des clients."""
    rng = random.Random(seed + 1)
    rows: list[Account] = []
    for cust in customers:
        cust_id, segment, opened = cust[0], cust[7], cust[8]
        _, low, high = SEGMENTS[segment]
        for _ in range(2 if rng.random() < 0.2 else 1):
            status = rng.choices(ACCOUNT_STATUSES, weights=[96, 3, 1])[0]
            account_opened = opened + timedelta(days=rng.randint(0, 365))
            rows.append(
                (
                    ids.account_id(len(rows)),
                    cust_id,
                    round(rng.uniform(low, high), -2),
                    status,
                    min(account_opened, REFERENCE_DATE),
                )
            )
    return rows


def build_merchants(n: int, seed: int = DEFAULT_SEED) -> list[Merchant]:
    """Marchands fictifs (raison sociale, catégorie, région)."""
    fake = Faker("fr_FR")
    fake.seed_instance(seed + 2)
    rng = random.Random(seed + 2)
    return [
        (
            ids.merchant_id(i),
            fake.company(),
            rng.choice(MERCHANT_CATEGORIES),
            rng.choices(REGIONS, weights=REGION_WEIGHTS)[0],
            REFERENCE_DATE - timedelta(days=rng.randint(30, 10 * 365)),
        )
        for i in range(n)
    ]


def iter_paysim_names(csv_path: Path, chunksize: int = 500_000) -> Iterator[str]:
    """nameOrig distincts du CSV PaySim, lus par blocs pour limiter la mémoire."""
    import pandas as pd

    seen: set[str] = set()
    for chunk in pd.read_csv(csv_path, usecols=["nameOrig"], chunksize=chunksize):
        for name in chunk["nameOrig"].unique():
            if name not in seen:
                seen.add(name)
                yield name


def _copy_rows(cur: psycopg.Cursor, table: str, columns: str, rows: list[tuple]) -> None:
    """Chargement en masse via COPY (beaucoup plus rapide que des INSERT)."""
    with cur.copy(f"COPY {table} ({columns}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    logger.info("%s : %d lignes chargées", table, len(rows))


def generate(
    conn: psycopg.Connection,
    n_customers: int,
    n_merchants: int,
    seed: int,
    reset: bool,
    paysim_csv: Path,
) -> None:
    """Crée le schéma et charge les données (sans effet si déjà chargées, sauf --reset)."""
    with conn.cursor() as cur:
        cur.execute(DDL)
        if reset:
            logger.warning("--reset : vidage des tables customers, accounts, merchants")
            cur.execute("TRUNCATE paysim_account_map, accounts, customers, merchants")
        cur.execute("SELECT count(*) FROM customers")
        already = cur.fetchone()[0]
        if already:
            logger.info("customers contient déjà %d lignes : génération ignorée", already)
        else:
            customers = build_customers(n_customers, seed)
            accounts = build_accounts(customers, seed)
            _copy_rows(
                cur,
                "customers",
                "customer_id, first_name, last_name, phone, email, cin, region, segment, opened_at",
                customers,
            )
            _copy_rows(
                cur, "accounts", "account_id, customer_id, daily_limit, status, opened_at", accounts
            )
            _copy_rows(
                cur,
                "merchants",
                "merchant_id, name, category, region, created_at",
                build_merchants(n_merchants, seed),
            )
        conn.commit()
        load_paysim_map(conn, paysim_csv)


def load_paysim_map(conn: psycopg.Connection, paysim_csv: Path) -> None:
    """Charge la correspondance nameOrig -> account_id si le CSV PaySim est disponible."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM paysim_account_map")
        if cur.fetchone()[0]:
            logger.info("paysim_account_map déjà chargée")
            return
        if not paysim_csv.exists():
            logger.warning(
                "CSV PaySim absent (%s) : paysim_account_map non chargée. La correspondance reste "
                "calculable par fraudguard.common.ids.paysim_account_id().",
                paysim_csv,
            )
            return
        cur.execute("SELECT count(*) FROM accounts")
        n_accounts = cur.fetchone()[0]
        logger.info("Correspondance PaySim -> %d comptes depuis %s", n_accounts, paysim_csv)
        total = 0
        with cur.copy("COPY paysim_account_map (paysim_name, account_id) FROM STDIN") as copy:
            for name in iter_paysim_names(paysim_csv):
                copy.write_row((name, ids.paysim_account_id(name, n_accounts)))
                total += 1
        conn.commit()
        logger.info("paysim_account_map : %d noms PaySim reliés", total)


def run_updates(conn: psycopg.Connection, count: int, interval: float, seed: int | None) -> None:
    """Simule des mises à jour continues : plafonds, statuts, déménagements (événements CDC 'u')."""
    rng = random.Random(seed)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM accounts")
        n_accounts = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM customers")
        n_customers = cur.fetchone()[0]
    if not n_accounts:
        raise SystemExit("Base bank vide : lancer d'abord la génération initiale.")

    done = 0
    while count <= 0 or done < count:
        action = rng.choices(["limit", "status", "move"], weights=[50, 20, 30])[0]
        with conn.cursor() as cur:
            if action == "limit":
                acc = ids.account_id(rng.randrange(n_accounts))
                factor = rng.choice([0.5, 0.8, 1.2, 1.5, 2.0])
                cur.execute(
                    "UPDATE accounts SET daily_limit = round(daily_limit * %s::numeric, -2), "
                    "updated_at = now() WHERE account_id = %s",
                    (factor, acc),
                )
                logger.info("Plafond de %s multiplié par %s", acc, factor)
            elif action == "status":
                acc = ids.account_id(rng.randrange(n_accounts))
                status = rng.choice(ACCOUNT_STATUSES)
                cur.execute(
                    "UPDATE accounts SET status = %s, updated_at = now() WHERE account_id = %s",
                    (status, acc),
                )
                logger.info("Statut de %s -> %s", acc, status)
            else:
                cust = ids.customer_id(rng.randrange(n_customers))
                region = rng.choices(REGIONS, weights=REGION_WEIGHTS)[0]
                cur.execute(
                    "UPDATE customers SET region = %s, updated_at = now() WHERE customer_id = %s",
                    (region, cust),
                )
                logger.info("Déménagement de %s -> %s", cust, region)
        conn.commit()
        done += 1
        time.sleep(interval)
    logger.info("%d mises à jour effectuées", done)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Arguments de la ligne de commande."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--customers", type=int, default=DEFAULT_CUSTOMERS)
    parser.add_argument("--merchants", type=int, default=DEFAULT_MERCHANTS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--reset", action="store_true", help="vide et régénère les tables")
    parser.add_argument("--paysim-csv", type=Path, default=DEFAULT_PAYSIM_CSV)
    parser.add_argument("--updates", action="store_true", help="simule des mises à jour continues")
    parser.add_argument("--count", type=int, default=0, help="nombre de mises à jour (0 = infini)")
    parser.add_argument(
        "--interval", type=float, default=2.0, help="secondes entre deux mises à jour"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée : génération initiale ou simulation de mises à jour."""
    setup_logging()
    args = parse_args(argv)
    settings = get_settings()
    with psycopg.connect(settings.pg_bank_dsn) as conn:
        if args.updates:
            run_updates(conn, args.count, args.interval, seed=None)
        else:
            generate(conn, args.customers, args.merchants, args.seed, args.reset, args.paysim_csv)


if __name__ == "__main__":
    main()
