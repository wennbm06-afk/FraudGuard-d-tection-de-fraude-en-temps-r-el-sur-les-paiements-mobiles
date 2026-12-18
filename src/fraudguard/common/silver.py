"""Traitement Silver des transactions, commun au batch et au streaming (règle d'or).

`process()` enchaîne les règles de nettoyage (common/rules.py) et la pseudonymisation
(common/pii.py). Il est appelé par :
- silver/transactions.py (couche batch nocturne et flux Bronze -> Silver) ;
- speed/score_stream.py (couche speed, avant le calcul des features et le scoring).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from fraudguard.common import pii, rules

# Identifiants en clair -> clés pseudonymes
ID_COLUMNS = {"account_id": "account_key", "name_orig": "orig_key", "name_dest": "dest_key"}
ID_KINDS = {"account_id": "account", "name_orig": "paysim_orig", "name_dest": "paysim_dest"}

SILVER_COLUMNS = [
    "transaction_id",
    "event_ts",
    "event_date",
    "step",
    "type",
    "amount",
    "account_key",
    "orig_key",
    "dest_key",
    "dest_is_merchant",
    "old_balance_orig",
    "new_balance_orig",
    "old_balance_dest",
    "new_balance_dest",
    "is_fraud",
    "is_flagged_fraud",
    "channel",
    "location",
    "_source",
    "_silver_ts",
]


@dataclass(frozen=True)
class SilverOutput:
    """Résultat de process() : lignes Silver, quarantaine et correspondances d'identifiants."""

    transactions: DataFrame
    quarantine: DataFrame
    id_map: DataFrame


def process(df: DataFrame, salt: str) -> SilverOutput:
    """Traitement Silver commun au batch et au streaming (aucune autre implémentation)."""
    valid, rejected = rules.transform_transactions(df)
    valid = valid.withColumn("dest_is_merchant", F.col("name_dest").startswith("M"))
    id_map = rules.union_sources(
        *[pii.id_map(valid, col, ID_KINDS[col], salt) for col in ID_COLUMNS]
    ).distinct()
    silver = (
        pii.pseudonymize(valid, ID_COLUMNS, salt)
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("_silver_ts", F.current_timestamp())
        .select(*SILVER_COLUMNS)
    )
    # La quarantaine est aussi pseudonymisée : aucun identifiant en clair dans silver/.
    quarantine = (
        pii.pseudonymize(rejected, ID_COLUMNS, salt)
        .withColumn("event_ts", F.col("event_ts").cast("string"))
        .withColumn("_silver_ts", F.current_timestamp())
    )
    return SilverOutput(silver, quarantine, id_map)
