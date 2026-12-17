"""Gold cube : gold/fraud_cube en Spark SQL (CUBE) par type, heure, segment et région.

Mesures : nombre de transactions, nombre de fraudes, montant total, montant frauduleux, taux.
`grouping_id` identifie le niveau d'agrégation (0 = détail, 15 = total général).

    python -m fraudguard.gold.cube            # écrit la table + affiche l'EXPLAIN
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession

from fraudguard.common.config import Settings, get_settings
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.spark_session import get_spark

logger = logging.getLogger(__name__)

CUBE_SQL = """
SELECT
    type,
    hour_of_day,
    segment,
    customer_region                                   AS region,
    GROUPING_ID(type, hour_of_day, segment, customer_region) AS grouping_id,
    COUNT(*)                                          AS nb_transactions,
    SUM(is_fraud)                                     AS nb_frauds,
    ROUND(SUM(amount), 2)                             AS total_amount,
    ROUND(SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END), 2) AS fraud_amount,
    ROUND(SUM(is_fraud) / COUNT(*), 6)                AS fraud_rate
FROM features
GROUP BY CUBE(type, hour_of_day, segment, customer_region)
"""

EXAMPLE_QUERIES = {
    "Fraude par type (toutes heures, segments, régions)": """
        SELECT type, nb_transactions, nb_frauds, fraud_amount, fraud_rate
        FROM cube WHERE grouping_id = 7 ORDER BY nb_frauds DESC""",
    "Évolution horaire de la fraude sur TRANSFER": """
        SELECT hour_of_day, nb_transactions, nb_frauds, fraud_amount
        FROM cube WHERE grouping_id = 3 AND type = 'TRANSFER' ORDER BY hour_of_day""",
    "Segments x régions les plus touchés (montant frauduleux)": """
        SELECT segment, region, nb_frauds, fraud_amount, fraud_rate
        FROM cube WHERE grouping_id = 12 ORDER BY fraud_amount DESC LIMIT 10""",
}


def build_cube(spark: SparkSession, features: DataFrame) -> DataFrame:
    """Applique la requête CUBE sur les features."""
    features.createOrReplaceTempView("features")
    return spark.sql(CUBE_SQL)


def run(spark: SparkSession, settings: Settings, explain: bool = True) -> DataFrame:
    """Calcule et écrit gold/fraud_cube ; affiche le plan et les requêtes d'exemple."""
    features = spark.read.format("delta").load(settings.table_path("gold", "features"))
    cube = build_cube(spark, features)
    if explain:
        logger.info("EXPLAIN du cube :\n%s", cube._jdf.queryExecution().simpleString())
    path = settings.table_path("gold", "fraud_cube")
    cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    stored = spark.read.format("delta").load(path)
    stored.createOrReplaceTempView("cube")
    logger.info("gold.fraud_cube : %d cellules", stored.count())
    for title, sql in EXAMPLE_QUERIES.items():
        rows = spark.sql(sql).limit(12).collect()
        logger.info("%s :\n%s", title, "\n".join(str(r.asDict()) for r in rows))
    return stored


def main() -> None:
    """Point d'entrée."""
    setup_logging()
    spark = get_spark("gold-cube", with_kafka=False)
    try:
        run(spark, get_settings())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
