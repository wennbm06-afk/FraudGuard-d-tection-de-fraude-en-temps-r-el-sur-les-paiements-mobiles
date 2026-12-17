"""Pseudonymisation des identifiants (SHA-256 salé) : fonctions pures DataFrame -> DataFrame.

Le sel (PII_SALT) est secret : sans lui, on ne peut pas recalculer la clé d'un identifiant connu.
La table de correspondance identifiant -> clé est écrite à part, dans silver_restricted/.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Colonnes PII interdites hors de la source et de Bronze (contrôlées par les tests et par GX).
PII_COLUMNS = frozenset({"first_name", "last_name", "email", "phone", "cin"})


def hash_id(col: str | Column, salt: str) -> Column:
    """Clé pseudonyme : SHA-256(sel || identifiant) en hexadécimal ; null si id null."""
    c = F.col(col) if isinstance(col, str) else col
    return F.when(c.isNull(), F.lit(None)).otherwise(F.sha2(F.concat(F.lit(salt), c), 256))


def pseudonymize(df: DataFrame, mapping: dict[str, str], salt: str) -> DataFrame:
    """Remplace chaque colonne identifiante par sa clé : {colonne_en_clair: colonne_clé}."""
    out = df
    for clear, key in mapping.items():
        out = out.withColumn(key, hash_id(clear, salt))
    return out.drop(*mapping.keys())


def id_map(df: DataFrame, column: str, kind: str, salt: str) -> DataFrame:
    """Correspondance (kind, id_clair, clé) pour silver_restricted/ (équipe risque uniquement)."""
    return (
        df.select(F.col(column).alias("clear_id"))
        .where(F.col("clear_id").isNotNull())
        .distinct()
        .select(
            F.lit(kind).alias("id_kind"),
            "clear_id",
            hash_id("clear_id", salt).alias("pseudo_key"),
        )
    )


def drop_pii(df: DataFrame) -> DataFrame:
    """Supprime toute colonne PII (nom, e-mail, téléphone, CIN)."""
    return df.drop(*[c for c in df.columns if c in PII_COLUMNS])
