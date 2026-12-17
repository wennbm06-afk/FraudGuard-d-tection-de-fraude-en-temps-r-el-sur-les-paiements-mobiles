"""Silver CDC : application des événements Debezium (Bronze) par MERGE dans silver/customers,
silver/accounts et silver/merchants (dernière version par clé, sans PII).

- op c / r / u : insertion, ou mise à jour si l'événement est plus récent. L'ordre est donné par
  l'offset Kafka (une clé reste dans la même partition, l'offset ordonne ses événements) ;
- op d : suppression.
Idempotent : rejouer les mêmes événements ne change rien (condition « plus récent »).

    python -m fraudguard.silver.cdc
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from fraudguard.common import pii
from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.delta_utils import ID_MAP_KEYS, merge_insert_new
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

META = ["_op", "_cdc_offset", "_cdc_ts"]


def _row(*fields: tuple[str, DataType]) -> StructType:
    return StructType([StructField(name, dtype, True) for name, dtype in fields])


CUSTOMER_ROW = _row(
    ("customer_id", StringType()),
    ("first_name", StringType()),
    ("last_name", StringType()),
    ("phone", StringType()),
    ("email", StringType()),
    ("cin", StringType()),
    ("region", StringType()),
    ("segment", StringType()),
    ("opened_at", IntegerType()),  # jours depuis 1970-01-01 (encodage Debezium des DATE)
    ("updated_at", StringType()),
)
ACCOUNT_ROW = _row(
    ("account_id", StringType()),
    ("customer_id", StringType()),
    ("daily_limit", DoubleType()),
    ("status", StringType()),
    ("opened_at", IntegerType()),
    ("updated_at", StringType()),
)
MERCHANT_ROW = _row(
    ("merchant_id", StringType()),
    ("name", StringType()),
    ("category", StringType()),
    ("region", StringType()),
    ("created_at", IntegerType()),
    ("updated_at", StringType()),
)


def envelope_schema(row: StructType) -> StructType:
    """Enveloppe Debezium (JSON sans schéma)."""
    return StructType(
        [
            StructField("before", row, True),
            StructField("after", row, True),
            StructField("op", StringType(), True),
            StructField("ts_ms", LongType(), True),
            StructField("source", _row(("lsn", LongType()), ("ts_ms", LongType())), True),
        ]
    )


def _epoch_days(col: str) -> Column:
    return F.date_add(F.lit("1970-01-01").cast("date"), F.col(col))


def _customers(df: DataFrame, salt: str) -> DataFrame:
    return pii.drop_pii(df).select(
        pii.hash_id("customer_id", salt).alias("customer_key"),
        "region",
        "segment",
        _epoch_days("opened_at").alias("opened_at"),
        F.to_timestamp("updated_at").alias("updated_at"),
        *META,
    )


def _accounts(df: DataFrame, salt: str) -> DataFrame:
    return df.select(
        pii.hash_id("account_id", salt).alias("account_key"),
        pii.hash_id("customer_id", salt).alias("customer_key"),
        "daily_limit",
        "status",
        _epoch_days("opened_at").alias("opened_at"),
        F.to_timestamp("updated_at").alias("updated_at"),
        *META,
    )


def _merchants(df: DataFrame, _salt: str) -> DataFrame:
    # Personnes morales : pas de donnée personnelle, identifiant conservé.
    return df.select(
        "merchant_id",
        "name",
        "category",
        "region",
        _epoch_days("created_at").alias("created_at"),
        F.to_timestamp("updated_at").alias("updated_at"),
        *META,
    )


@dataclass(frozen=True)
class CdcTable:
    """Table CDC : schéma de ligne, clé source, clé Silver, projection Silver (sans PII)."""

    name: str
    row_schema: StructType
    source_key: str
    silver_key: str
    project: Callable[[DataFrame, str], DataFrame]
    id_kinds: tuple[tuple[str, str], ...] = ()  # (colonne en clair, kind) pour silver_restricted


CDC_TABLES = [
    CdcTable(
        "customers", CUSTOMER_ROW, "customer_id", "customer_key", _customers,
        (("customer_id", "customer"),),
    ),
    CdcTable(
        "accounts", ACCOUNT_ROW, "account_id", "account_key", _accounts,
        (("account_id", "account"), ("customer_id", "customer")),
    ),
    CdcTable("merchants", MERCHANT_ROW, "merchant_id", "merchant_id", _merchants),
]  # fmt: skip


def latest_rows(bronze: DataFrame, table: CdcTable) -> DataFrame:
    """Dernier événement par clé (ligne `after`, ou `before` pour un delete) + métadonnées."""
    env = F.from_json("value", envelope_schema(table.row_schema))
    parsed = bronze.select(env.alias("e"), "offset").select("e.*", "offset")
    keyed = parsed.withColumn(
        "_key", F.coalesce(F.col(f"after.{table.source_key}"), F.col(f"before.{table.source_key}"))
    ).where(F.col("_key").isNotNull())
    w = Window.partitionBy("_key").orderBy(F.col("offset").desc())
    latest = keyed.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    return latest.select(
        F.when(F.col("op") == "d", F.col("before")).otherwise(F.col("after")).alias("r"),
        F.col("op").alias("_op"),
        F.col("offset").alias("_cdc_offset"),
        (F.col("ts_ms") / 1000).cast("timestamp").alias("_cdc_ts"),
    ).select("r.*", *META)


def apply_changes(spark: SparkSession, changes: DataFrame, table: CdcTable, path: str) -> None:
    """MERGE des derniers changements dans la table Silver (création au premier passage)."""
    if not DeltaTable.isDeltaTable(spark, path):
        changes.where(F.col("_op") != "d").write.format("delta").save(path)
        return
    key = table.silver_key
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(changes.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedDelete(condition="s._op = 'd' AND s._cdc_offset > t._cdc_offset")
        .whenMatchedUpdateAll(condition="s._op <> 'd' AND s._cdc_offset > t._cdc_offset")
        .whenNotMatchedInsertAll(condition="s._op <> 'd'")
        .execute()
    )


def run(spark: SparkSession, settings: Settings, salt: str) -> dict[str, int]:
    """Applique le CDC des trois tables ; renvoie le nombre de lignes Silver par table."""
    counts = {}
    id_maps = []
    for table in CDC_TABLES:
        bronze_path = settings.table_path("bronze", f"cdc_{table.name}")
        if not DeltaTable.isDeltaTable(spark, bronze_path):
            logger.warning("%s absente : table ignorée", bronze_path)
            continue
        rows = latest_rows(spark.read.format("delta").load(bronze_path), table)
        rows.persist()
        silver_path = settings.table_path("silver", table.name)
        apply_changes(spark, table.project(rows, salt), table, silver_path)
        id_maps += [pii.id_map(rows, col, kind, salt) for col, kind in table.id_kinds]
        counts[table.name] = spark.read.format("delta").load(silver_path).count()
        rows.unpersist()
        logger.info("silver.%s : %d lignes", table.name, counts[table.name])
    if id_maps:
        merged = id_maps[0]
        for extra in id_maps[1:]:
            merged = merged.unionByName(extra)
        merge_insert_new(
            spark,
            merged.distinct(),
            settings.table_path("silver_restricted", "id_map"),
            ID_MAP_KEYS,
        )
    return counts


def main() -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    spark = get_spark("silver-cdc", with_kafka=False)
    try:
        run(spark, settings, get_pii_salt())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
