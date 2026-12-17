"""Règles de nettoyage et de validation des transactions : SOURCE UNIQUE batch et streaming.

Toutes les fonctions sont pures (DataFrame -> DataFrame) et fonctionnent indifféremment sur un
DataFrame statique (batch nocturne) ou sur un micro-batch (foreachBatch du streaming).

Point d'entrée : `transform_transactions(df) -> (valides, rejetées)`.
Entrées acceptées (même schéma, celui du message Kafka + `_source`) :
- `parse_kafka_transactions` : valeur JSON brute de bronze/transactions_raw ;
- `paysim_to_transactions` : lignes de bronze/paysim_raw (historique).
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from fraudguard.common.reference import (
    CHANNEL_WEIGHTS,
    CHANNELS,
    PAYSIM_TYPES,
    REGION_WEIGHTS,
    REGIONS,
)
from fraudguard.common.schemas import PAYSIM_TO_MESSAGE, TRANSACTION_SCHEMA

MAX_AMOUNT = 1e8  # borne haute de vraisemblance (PaySim : max environ 9,2e7)


def rejection_rules() -> list[tuple[str, Column]]:
    """Règles de rejet (motif, condition de rejet), évaluées après normalize()."""
    return [
        (
            "missing_transaction_id",
            F.col("transaction_id").isNull() | (F.col("transaction_id") == ""),
        ),
        ("invalid_event_ts", F.col("event_ts").isNull()),
        ("invalid_type", F.col("type").isNull() | ~F.col("type").isin(PAYSIM_TYPES)),
        (
            "invalid_amount",
            F.col("amount").isNull() | (F.col("amount") < 0) | (F.col("amount") > MAX_AMOUNT),
        ),
        ("missing_account", F.col("account_id").isNull()),
        ("invalid_label", F.col("is_fraud").isNull() | ~F.col("is_fraud").isin(0, 1)),
    ]


# ------------------------------------------------------------------ entrées
def parse_kafka_transactions(df: DataFrame) -> DataFrame:
    """bronze/transactions_raw -> colonnes du message (JSON illisible -> champs null -> rejet)."""
    parsed = F.from_json(F.col("value"), TRANSACTION_SCHEMA)
    return df.select(parsed.alias("m"), "_source").select("m.*", "_source")


def account_id_expr(name: Column, n_accounts: int) -> Column:
    """Version Spark de fraudguard.common.ids.paysim_account_id (même résultat, testé).

    SHA-256(nameOrig) -> 8 premiers octets (16 hex) -> entier non signé -> modulo -> ACC-xxxxxxx.
    """
    as_int = F.conv(F.substring(F.sha2(name, 256), 1, 16), 16, 10).cast("decimal(20,0)")
    index = (as_int % F.lit(n_accounts)).cast("long") + 1
    return F.concat(F.lit("ACC-"), F.lpad(index.cast("string"), 7, "0"))


def _weighted_choice(seed: Column, values: list[str], weights: list[float]) -> Column:
    """Choix pondéré déterministe à partir d'une graine (chaîne) : CASE WHEN sur un tirage 0-99."""
    draw = F.pmod(F.conv(F.substring(F.sha2(seed, 256), 1, 8), 16, 10).cast("long"), F.lit(100))
    total = sum(weights)
    expr, cumulative = None, 0.0
    for value, weight in zip(values, weights, strict=True):
        cumulative += 100 * weight / total
        cond = draw < F.lit(cumulative)
        expr = F.when(cond, value) if expr is None else expr.when(cond, value)
    return expr.otherwise(values[-1])


def paysim_to_transactions(df: DataFrame, n_accounts: int, epoch: str) -> DataFrame:
    """bronze/paysim_raw -> schéma du message, enrichi de façon déterministe (rejouable).

    - transaction_id : `ps-` + hachage de la ligne (stable d'un recalcul à l'autre) ;
    - event_ts : epoch + (step - 1) heures ;
    - account_id : correspondance déterministe, la même que celle du producteur ;
    - channel / location : simulés de façon déterministe (mêmes répartitions que le producteur).
    """
    renamed = df.select(
        *[F.col(src).alias(dst) for src, dst in PAYSIM_TO_MESSAGE.items()],
        F.col("_source"),
    )
    row_fields = [
        F.coalesce(F.col(c).cast("string"), F.lit("")) for c in PAYSIM_TO_MESSAGE.values()
    ]
    tx_id = F.concat(F.lit("ps-"), F.substring(F.sha2(F.concat_ws("|", *row_fields), 256), 1, 32))
    event_ts = F.date_format(
        F.timestamp_seconds(
            F.unix_timestamp(F.lit(epoch).cast("timestamp")) + (F.col("step") - 1) * 3600
        ),
        "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
    )
    enriched = (
        renamed.withColumn("transaction_id", tx_id)
        .withColumn("event_ts", event_ts)
        .withColumn("account_id", account_id_expr(F.col("name_orig"), n_accounts))
        .withColumn(
            "channel",
            _weighted_choice(F.concat(tx_id, F.lit("|channel")), CHANNELS, CHANNEL_WEIGHTS),
        )
        .withColumn(
            "location",
            _weighted_choice(F.concat(tx_id, F.lit("|location")), REGIONS, REGION_WEIGHTS),
        )
    )
    return enriched.select(*TRANSACTION_SCHEMA.fieldNames(), "_source")


# --------------------------------------------------------------- nettoyage
def normalize(df: DataFrame) -> DataFrame:
    """Typage et normalisation : identifiants nettoyés, type en majuscules, event_ts typé."""
    return (
        df.withColumn("transaction_id", F.trim("transaction_id"))
        .withColumn("account_id", F.trim("account_id"))
        .withColumn("type", F.upper(F.trim("type")))
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("channel", F.lower(F.trim("channel")))
    )


def flag_invalid(df: DataFrame) -> DataFrame:
    """Ajoute `_rejection_reason` : motifs séparés par « ; », null si la ligne est valide."""
    reasons = [F.when(cond, F.lit(reason)) for reason, cond in rejection_rules()]
    joined = F.concat_ws(";", *reasons)
    return df.withColumn("_rejection_reason", F.when(joined != "", joined))


def deduplicate(df: DataFrame) -> DataFrame:
    """Une seule ligne par transaction_id (le premier événement, par event_ts)."""
    return df.dropDuplicates(["transaction_id"]) if df.isStreaming else _keep_first(df)


def _keep_first(df: DataFrame) -> DataFrame:
    from pyspark.sql import Window

    w = Window.partitionBy("transaction_id").orderBy(F.col("event_ts").asc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def transform_transactions(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Chaîne Silver commune : normalisation, validation, séparation, déduplication.

    Renvoie (valides dédupliquées, rejetées avec `_rejection_reason`).
    """
    flagged = flag_invalid(normalize(df))
    valid = deduplicate(flagged.where(F.col("_rejection_reason").isNull())).drop(
        "_rejection_reason"
    )
    rejected = flagged.where(F.col("_rejection_reason").isNotNull())
    return valid, rejected


def union_sources(*dfs: DataFrame) -> DataFrame:
    """Union par nom de colonnes de plusieurs sources au schéma du message."""
    return reduce(lambda a, b: a.unionByName(b), dfs)
