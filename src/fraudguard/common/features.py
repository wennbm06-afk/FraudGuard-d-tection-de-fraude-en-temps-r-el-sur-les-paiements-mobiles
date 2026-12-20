"""Feature engineering partagé batch / speed (fonctions pures DataFrame -> DataFrame).

Fenêtre d'une heure par compte, deux implémentations au résultat identique (testé) :
- batch : `add_window_features(df)` sur tout l'historique (fenêtre glissante Spark) ;
- speed : `add_window_features_streaming(batch, history)` dans foreachBatch, qui ajoute au
  micro-batch l'historique récent gardé en mémoire (speed/state.py), applique LA MÊME fonction de
  fenêtre, puis ne garde que les lignes du micro-batch.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from fraudguard.common.reference import CHANNELS, PAYSIM_TYPES

WINDOW_MS = 3_600_000  # 1 heure

# Features dérivées des soldes PaySim : source de FUITE DE DONNÉES (voir docs/ml_results.md).
BALANCE_FEATURES = [
    "old_balance_orig",
    "new_balance_orig",
    "old_balance_dest",
    "new_balance_dest",
    "amount_to_balance_ratio",
    "balance_error_orig",
    "balance_error_dest",
]
BASE_FEATURES = [
    "amount",
    "hour_of_day",
    "tx_count_1h",
    "tx_amount_1h",
    "is_new_beneficiary",
    "dest_is_merchant",
    "customer_tenure_days",
    "amount_to_limit",
]
CATEGORICAL_FEATURES = ["type", "channel", "segment"]
TYPE_VALUES = PAYSIM_TYPES
CHANNEL_VALUES = CHANNELS


def _event_ms() -> F.Column:
    return (F.col("event_ts").cast("double") * 1000).cast("long")


def sample_accounts(df: DataFrame, share: float, keep: Sequence[str] = ()) -> DataFrame:
    """Garde une part déterministe des comptes, avec TOUT leur historique (fenêtres exactes).

    `keep` : clés de comptes toujours conservées (compte client de démonstration).
    """
    if share >= 1.0:
        return df
    bucket = F.pmod(F.hash("account_key"), F.lit(10_000))
    return df.where((bucket < int(share * 10_000)) | F.col("account_key").isin(list(keep)))


def add_static_features(df: DataFrame) -> DataFrame:
    """Features ligne à ligne : ratios et écarts de solde, heure de la journée."""
    return (
        df.withColumn(
            "amount_to_balance_ratio", F.col("amount") / (F.col("old_balance_orig") + F.lit(1.0))
        )
        # Écart entre le mouvement de solde observé et le montant (0 si cohérent)
        .withColumn(
            "balance_error_orig",
            F.col("old_balance_orig") - F.col("new_balance_orig") - F.col("amount"),
        )
        .withColumn(
            "balance_error_dest",
            F.col("new_balance_dest") - F.col("old_balance_dest") - F.col("amount"),
        )
        .withColumn("hour_of_day", F.hour("event_ts"))
        .withColumn("dest_is_merchant", F.col("dest_is_merchant").cast("int"))
    )


def add_window_features(df: DataFrame) -> DataFrame:
    """Nombre et montant des transactions du même compte dans l'heure PRÉCÉDENTE (hors ligne
    courante), et nouveau bénéficiaire (premier envoi du compte vers ce destinataire)."""
    ordered = df.withColumn("_ms", _event_ms())
    last_hour = Window.partitionBy("account_key").orderBy("_ms").rangeBetween(-WINDOW_MS, -1)
    pair = Window.partitionBy("account_key", "dest_key").orderBy("_ms", "transaction_id")
    return (
        ordered.withColumn("tx_count_1h", F.count("*").over(last_hour))
        .withColumn("tx_amount_1h", F.coalesce(F.sum("amount").over(last_hour), F.lit(0.0)))
        .withColumn("is_new_beneficiary", (F.row_number().over(pair) == 1).cast("int"))
        .drop("_ms")
    )


def add_window_features_streaming(
    batch: DataFrame, history: DataFrame, seen_pairs: DataFrame | None = None
) -> DataFrame:
    """Version speed : historique récent (>= min(event_ts) - 1 h) + micro-batch, même fenêtre.

    `seen_pairs` (account_key, dest_key) déjà vus AVANT l'historique récent : nécessaire au
    calcul exact de is_new_beneficiary (l'historique d'une heure ne suffit pas).
    """
    cols = batch.columns
    union = batch.withColumn("_current", F.lit(True)).unionByName(
        history.select(*cols).withColumn("_current", F.lit(False))
    )
    computed = add_window_features(union).where("_current").drop("_current")
    if seen_pairs is not None:
        known = (
            seen_pairs.select("account_key", "dest_key").distinct().withColumn("_seen", F.lit(1))
        )
        computed = (
            computed.join(known, ["account_key", "dest_key"], "left")
            .withColumn(
                "is_new_beneficiary",
                F.when(F.col("_seen").isNotNull(), F.lit(0)).otherwise(F.col("is_new_beneficiary")),
            )
            .drop("_seen")
        )
    return computed.select(*cols, "tx_count_1h", "tx_amount_1h", "is_new_beneficiary")


def pair_index(df: DataFrame) -> DataFrame:
    """Empreinte 64 bits du couple compte/bénéficiaire et date en ms (index de la couche speed)."""
    return df.select(F.xxhash64("account_key", "dest_key").alias("pair"), _event_ms().alias("ms"))


def add_customer_features(df: DataFrame, accounts: DataFrame, customers: DataFrame) -> DataFrame:
    """Jointure référentiel (Silver CDC) : segment, région, ancienneté, plafond, statut."""
    acc = accounts.select(
        "account_key", "customer_key", "daily_limit", F.col("status").alias("account_status")
    )
    cust = customers.select(
        "customer_key", "segment", F.col("region").alias("customer_region"), "opened_at"
    )
    return (
        df.join(acc, "account_key", "left")
        .join(cust, "customer_key", "left")
        .withColumn(
            "customer_tenure_days",
            F.coalesce(F.datediff(F.to_date("event_ts"), F.col("opened_at")), F.lit(0)),
        )
        .withColumn(
            "amount_to_limit",
            F.col("amount") / F.greatest(F.coalesce(F.col("daily_limit"), F.lit(1.0)), F.lit(1.0)),
        )
        .withColumn("segment", F.coalesce("segment", F.lit("inconnu")))
        .withColumn("customer_region", F.coalesce("customer_region", F.lit("inconnue")))
        .withColumn("account_status", F.coalesce("account_status", F.lit("ACTIVE")))
        .drop("opened_at", "daily_limit")
    )


def build_features(
    tx: DataFrame, accounts: DataFrame, customers: DataFrame, window_done: bool = False
) -> DataFrame:
    """Chaîne complète (batch) : statiques + fenêtre + référentiel."""
    df = add_static_features(tx)
    if not window_done:
        df = add_window_features(df)
    return add_customer_features(df, accounts, customers)


def feature_columns(with_balance: bool) -> list[str]:
    """Features numériques utilisées par le modèle (avec ou sans les soldes PaySim)."""
    return BASE_FEATURES + (BALANCE_FEATURES if with_balance else [])
