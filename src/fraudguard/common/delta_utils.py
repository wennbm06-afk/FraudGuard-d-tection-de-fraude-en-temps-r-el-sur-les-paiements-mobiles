"""Utilitaires Delta Lake partagés (écritures idempotentes)."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def merge_insert_new(spark: SparkSession, df: DataFrame, path: str, keys: list[str]) -> None:
    """Insère les lignes dont la clé est absente de la table (créée au premier appel).

    Idempotent : rejouer le même DataFrame n'ajoute rien.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("append").save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    DeltaTable.forPath(spark, path).alias("t").merge(
        df.alias("s"), cond
    ).whenNotMatchedInsertAll().execute()


ID_MAP_KEYS = ["id_kind", "clear_id"]
