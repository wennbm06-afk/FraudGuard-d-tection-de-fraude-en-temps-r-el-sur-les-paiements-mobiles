"""Couche de service : copie légère des tables Gold vers PostgreSQL (base `analytics`).

L'API, l'application web/mobile et Superset lisent cette base plutôt que Delta : pas de JVM Spark
dans le backend, requêtes en quelques millisecondes. Les tables Delta restent la source de vérité
(Gold), cette copie est remplacée intégralement à chaque export (idempotent). Aucune PII :
seules des clés pseudonymisées et des agrégats sont copiés. Les tables applicatives
(utilisateurs, dossiers, règles, audit : api/schema.py) ne sont jamais écrasées.

    python -m fraudguard.gold.serving
"""

from __future__ import annotations

import csv
import io
import logging
from datetime import date, datetime

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.config import Settings, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

# Tables Gold exportées : nom Postgres -> (table Delta, colonnes, clé primaire)
EXPORTS: dict[str, tuple[str, list[str] | None, str | None]] = {
    "kpi_daily": ("kpi_daily", None, "event_date"),
    "fraud_cube": ("fraud_cube", None, None),
    "fraud_scores": (
        "fraud_scores",
        [
            "transaction_id",
            "account_key",
            "dest_key",
            "event_ts",
            "event_date",
            "type",
            "amount",
            "channel",
            "location",
            "is_fraud",
            "score",
            "prediction",
            "decision",
            "decision_reason",
            "rule_hits",
            "top_factors",
            "score_source",
            "model_version",
            "scored_ts",
        ],
        "transaction_id",
    ),
}

PG_TYPES = {
    "int": "INTEGER",
    "bigint": "BIGINT",
    "double": "DOUBLE PRECISION",
    "float": "DOUBLE PRECISION",
    "string": "TEXT",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMPTZ",
}


def ensure_database(settings: Settings) -> None:
    """Crée la base `analytics` si elle n'existe pas (le script d'init ne tourne qu'une fois)."""
    with psycopg.connect(settings.pg_dsn("postgres"), autocommit=True) as conn:
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (settings.pg_analytics_db,)
        ).fetchone()
        if not exists:
            conn.execute(
                sql.SQL("CREATE DATABASE {}").format(sql.Identifier(settings.pg_analytics_db))
            )
            logger.info("Base %s créée", settings.pg_analytics_db)
    from fraudguard.api.db.schema import init_app_schema  # tables applicatives (API)

    with psycopg.connect(settings.pg_dsn(settings.pg_analytics_db), autocommit=True) as conn:
        init_app_schema(conn)


def _ddl(name: str, df: DataFrame, pk: str | None) -> sql.Composed:
    cols = [
        sql.SQL("{} {}").format(
            sql.Identifier(f.name), sql.SQL(PG_TYPES.get(f.dataType.simpleString(), "TEXT"))
        )
        for f in df.schema.fields
    ]
    if pk:
        cols.append(sql.SQL("PRIMARY KEY ({})").format(sql.Identifier(pk)))
    return sql.SQL("CREATE TABLE {} ({})").format(sql.Identifier(name), sql.SQL(", ").join(cols))


def _csv_value(value: object) -> object:
    """Valeur au format attendu par COPY CSV (NULL = \\N, dates ISO 8601, booléens true/false)."""
    if value is None:
        return "\\N"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    return value


def copy_table(
    conn: psycopg.Connection, name: str, df: DataFrame, pk: str | None, batch_rows: int = 50_000
) -> int:
    """Remplace la table `name` par `df` en une transaction (jamais de table vide visible).

    Les lignes sont lues partition par partition (toLocalIterator) et envoyées par paquets :
    la mémoire du driver reste bornée même pour des millions de lignes (PaySim complet).
    """
    tmp = f"{name}__new"
    total = 0
    with conn.transaction():
        conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(tmp)))
        conn.execute(_ddl(tmp, df, pk))
        copy_sql = sql.SQL("COPY {} FROM STDIN WITH (FORMAT csv, NULL '\\N')").format(
            sql.Identifier(tmp)
        )
        with conn.cursor().copy(copy_sql) as copy:
            buf = io.StringIO()
            writer = csv.writer(buf, lineterminator="\n")
            for row in df.toLocalIterator(prefetchPartitions=False):
                writer.writerow([_csv_value(v) for v in row])
                total += 1
                if total % batch_rows == 0:
                    copy.write(buf.getvalue())
                    buf.seek(0)
                    buf.truncate()
            copy.write(buf.getvalue())
        # CASCADE : la vue transactions_history dépend de fraud_scores (recréée ensuite).
        conn.execute(sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(sql.Identifier(name)))
        conn.execute(
            sql.SQL("ALTER TABLE {} RENAME TO {}").format(sql.Identifier(tmp), sql.Identifier(name))
        )
    return total


def run(spark: SparkSession, settings: Settings) -> dict[str, int]:
    """Exporte les tables Gold disponibles ; renvoie le nombre de lignes par table."""
    ensure_database(settings)
    counts: dict[str, int] = {}
    with psycopg.connect(settings.pg_dsn(settings.pg_analytics_db)) as conn:
        for name, (table, cols, pk) in EXPORTS.items():
            path = settings.table_path("gold", table)
            try:
                df = spark.read.format("delta").load(path)
            except Exception:  # noqa: BLE001 - table pas encore produite
                logger.warning("gold.%s absente : ignorée", table)
                continue
            if cols:
                df = df.select(*cols)
            for col in ("rule_hits", "top_factors"):
                if col in df.columns:
                    df = df.withColumn(col, F.concat_ws(",", col))
            if "event_ts" in df.columns:
                df = df.withColumn("event_ts", F.col("event_ts").cast("timestamp"))
            counts[name] = copy_table(conn, name, df, pk)
            logger.info("analytics.%s : %d lignes", name, counts[name])
        if "fraud_scores" in counts:
            conn.execute("CREATE INDEX ON fraud_scores (event_ts DESC)")
            conn.execute("CREATE INDEX ON fraud_scores (account_key, event_ts DESC)")
            conn.execute("CREATE INDEX ON fraud_scores (decision, score DESC)")
            # Statistiques par règle calculées une fois par export (tableau de bord instantané)
            conn.execute("DROP TABLE IF EXISTS rule_stats")
            conn.execute(
                """CREATE TABLE rule_stats AS
                   SELECT code, count(*) AS hits,
                          count(*) FILTER (WHERE is_fraud = 1) AS true_frauds
                   FROM fraud_scores
                   CROSS JOIN LATERAL unnest(string_to_array(nullif(rule_hits, ''), ',')) AS code
                   GROUP BY code"""
            )
            # Dossiers jamais traités dont la transaction n'est plus suspecte après le recalcul
            stale = conn.execute(
                """DELETE FROM cases c
                   WHERE c.status = 'NEW' AND c.assignee IS NULL AND c.client_answer IS NULL
                     AND NOT EXISTS (SELECT 1 FROM case_events e
                                     WHERE e.transaction_id = c.transaction_id)
                     AND NOT EXISTS (SELECT 1 FROM fraud_scores f
                                     WHERE f.transaction_id = c.transaction_id
                                       AND f.decision IN ('REVIEW', 'BLOCK'))
                     AND NOT EXISTS (SELECT 1 FROM live_scores l
                                     WHERE l.transaction_id = c.transaction_id
                                       AND l.decision IN ('REVIEW', 'BLOCK'))"""
            ).rowcount
            logger.info("Dossiers périmés retirés : %d", stale)
            # Un dossier d'enquête par transaction mise en vérification ou bloquée (idempotent).
            opened = conn.execute(
                """INSERT INTO cases (transaction_id, priority, opened_at)
                   SELECT transaction_id,
                          CASE WHEN decision = 'BLOCK' THEN 'HIGH' ELSE 'MEDIUM' END, scored_ts
                   FROM fraud_scores WHERE decision IN ('REVIEW', 'BLOCK')
                   ON CONFLICT (transaction_id) DO NOTHING"""
            ).rowcount
            counts["cases_opened"] = opened
            logger.info("Dossiers d'enquête ouverts : %d", opened)
        from fraudguard.api.db.schema import refresh_history_view

        refresh_history_view(conn)
        conn.commit()
        conn.autocommit = True
        for table in (
            "fraud_scores",
            "cases",
            "live_scores",
        ):  # sans parallélisme : 64 Mo de /dev/shm
            conn.execute(sql.SQL("VACUUM (ANALYZE, PARALLEL 0) {}").format(sql.Identifier(table)))
    return counts


def main() -> None:
    """Point d'entrée."""
    setup_logging()
    spark = get_spark("gold-serving", with_kafka=False)
    try:
        run(spark, get_settings())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
