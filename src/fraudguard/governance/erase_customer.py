"""Droit à l'effacement (RGPD, art. 17) : suppression d'un client dans toutes les couches.

1. base `bank` : DELETE du client (cascade sur ses comptes) -> événements CDC `op='d'`, qui
   propagent la suppression en Bronze/Silver au prochain `silver.cdc` ;
2. Silver / Gold (Delta) : DELETE des lignes portant ses clés pseudonymisées (transactions,
   quarantaine, features, scores, id_map) ;
3. base de service `analytics` : DELETE des scores (batch et temps réel) et alertes, et du compte
   de l'application mobile (notifications, passkeys, abonnements push) ;
4. VACUUM (rétention 0 h, option `--vacuum`) pour supprimer physiquement les anciens fichiers
   Parquet ; sinon ils disparaissent au prochain VACUUM hebdomadaire (DAG de maintenance, 7 j).

Les clés étant des SHA-256 salés, elles sont recalculées à partir des identifiants clairs
(customer_id, account_id) : aucun stockage supplémentaire n'est nécessaire.

    python -m fraudguard.governance.erase_customer CUS-0000042 [--dry-run] [--vacuum]
"""

from __future__ import annotations

import argparse
import hashlib
import logging

import psycopg
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

# (couche, table, colonne portant la clé)
DELTA_TARGETS = [
    ("silver", "transactions", "account_key"),
    ("silver", "quarantine", "account_key"),
    ("silver", "accounts", "account_key"),
    ("silver", "customers", "customer_key"),
    ("gold", "features", "account_key"),
    ("gold", "fraud_scores", "account_key"),
    ("silver_restricted", "id_map", "pseudo_key"),
]


def pseudo_key(value: str, salt: str) -> str:
    """Même calcul que common.pii.hash_id : sha256(sel || identifiant)."""
    return hashlib.sha256((salt + value).encode("utf-8")).hexdigest()


def customer_accounts(settings: Settings, customer_id: str) -> list[str]:
    """Comptes du client dans la base bank."""
    with psycopg.connect(settings.pg_bank_dsn) as conn:
        rows = conn.execute(
            "SELECT account_id FROM accounts WHERE customer_id = %s", (customer_id,)
        ).fetchall()
    return [r[0] for r in rows]


def erase_app_accounts(conn: psycopg.Connection, accounts: list[str]) -> dict[str, int]:
    """Comptes de l'application mobile rattachés : notifications, passkeys et abonnements push
    (supprimés en cascade avec l'utilisateur)."""
    users = [
        r[0]
        for r in conn.execute(
            "SELECT username FROM users WHERE account_id = ANY(%s)", (accounts,)
        ).fetchall()
    ]
    if not users:
        return {}
    report = {}
    for table in ("passkeys", "push_subscriptions"):  # comptés avant la cascade
        report[f"analytics.{table}"] = conn.execute(
            f"SELECT count(*) FROM {table} WHERE username = ANY(%s)",  # noqa: S608 - liste fixe
            (users,),
        ).fetchone()[0]
    report["analytics.notifications"] = conn.execute(
        "DELETE FROM notifications WHERE username = ANY(%s)", (users,)
    ).rowcount
    report["analytics.users"] = conn.execute(
        "DELETE FROM users WHERE username = ANY(%s)", (users,)
    ).rowcount
    return report


def erase(
    spark: SparkSession, settings: Settings, customer_id: str, dry_run: bool, vacuum: bool
) -> dict[str, int]:
    """Supprime le client partout ; renvoie le nombre de lignes concernées par table."""
    salt = get_pii_salt()
    accounts = customer_accounts(settings, customer_id)
    keys = [pseudo_key(customer_id, salt)] + [pseudo_key(a, salt) for a in accounts]
    logger.info("Client %s : %d compte(s), %d clé(s)", customer_id, len(accounts), len(keys))
    report: dict[str, int] = {}

    for layer, table, column in DELTA_TARGETS:
        path = settings.table_path(layer, table)
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        condition = F.col(column).isin(keys)
        n = spark.read.format("delta").load(path).where(condition).count()
        report[f"{layer}.{table}"] = n
        if n and not dry_run:
            dt = DeltaTable.forPath(spark, path)
            dt.delete(condition)
            if vacuum:
                spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
                dt.vacuum(0)

    with psycopg.connect(settings.pg_dsn(settings.pg_analytics_db)) as conn:
        for table in ("fraud_scores", "alerts", "live_scores", "payment_requests"):
            try:
                cur = conn.execute(
                    f"DELETE FROM {table} WHERE account_key = ANY(%s)",  # noqa: S608 - liste fixe
                    (keys,),
                )
                report[f"analytics.{table}"] = cur.rowcount
            except psycopg.errors.UndefinedTable:
                conn.rollback()
        try:
            report.update(erase_app_accounts(conn, accounts))
        except psycopg.errors.UndefinedTable:
            conn.rollback()
        if dry_run:
            conn.rollback()
        else:
            conn.commit()

    with psycopg.connect(settings.pg_bank_dsn) as conn:
        cur = conn.execute("DELETE FROM customers WHERE customer_id = %s", (customer_id,))
        report["bank.customers"] = cur.rowcount
        if dry_run:
            conn.rollback()
        else:
            conn.commit()

    logger.info("%s effacement : %s", "Simulation d'" if dry_run else "Bilan de l'", report)
    return report


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Droit à l'effacement d'un client")
    parser.add_argument("customer_id", help="ex. CUS-0000042")
    parser.add_argument("--dry-run", action="store_true", help="compte sans supprimer")
    parser.add_argument("--vacuum", action="store_true", help="purge physique immédiate")
    args = parser.parse_args(argv)
    spark = get_spark("erase-customer", with_kafka=False)
    try:
        erase(spark, get_settings(), args.customer_id, args.dry_run, args.vacuum)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
