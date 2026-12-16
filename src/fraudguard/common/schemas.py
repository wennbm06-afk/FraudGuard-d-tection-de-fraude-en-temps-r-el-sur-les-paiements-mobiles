"""Schémas Spark partagés (source unique) : CSV PaySim et message Kafka `transactions`.

Le schéma du message est aussi publié en JSON Schema dans docs/schemas/transaction.schema.json ;
un test vérifie que les deux restent alignés.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# CSV PaySim brut (noms de colonnes d'origine, lus avec un schéma explicite en Bronze).
PAYSIM_CSV_SCHEMA = StructType(
    [
        StructField("step", IntegerType(), False),
        StructField("type", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("nameOrig", StringType(), False),
        StructField("oldbalanceOrg", DoubleType(), False),
        StructField("newbalanceOrig", DoubleType(), False),
        StructField("nameDest", StringType(), False),
        StructField("oldbalanceDest", DoubleType(), False),
        StructField("newbalanceDest", DoubleType(), False),
        StructField("isFraud", IntegerType(), False),
        StructField("isFlaggedFraud", IntegerType(), False),
    ]
)

# Message JSON du topic `transactions` (clé Kafka = account_id).
# Tous les champs sont nullable : Bronze garde la valeur brute, la validation se fait en Silver.
# event_ts reste une chaîne ISO-8601 UTC : le typage est une règle Silver (common/rules.py).
TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("step", IntegerType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("name_orig", StringType(), True),
        StructField("account_id", StringType(), True),
        StructField("old_balance_orig", DoubleType(), True),
        StructField("new_balance_orig", DoubleType(), True),
        StructField("name_dest", StringType(), True),
        StructField("old_balance_dest", DoubleType(), True),
        StructField("new_balance_dest", DoubleType(), True),
        StructField("is_fraud", IntegerType(), True),
        StructField("is_flagged_fraud", IntegerType(), True),
        StructField("channel", StringType(), True),
        StructField("location", StringType(), True),
    ]
)

# Correspondance colonnes CSV PaySim -> champs du message (renommage snake_case).
PAYSIM_TO_MESSAGE = {
    "step": "step",
    "type": "type",
    "amount": "amount",
    "nameOrig": "name_orig",
    "oldbalanceOrg": "old_balance_orig",
    "newbalanceOrig": "new_balance_orig",
    "nameDest": "name_dest",
    "oldbalanceDest": "old_balance_dest",
    "newbalanceDest": "new_balance_dest",
    "isFraud": "is_fraud",
    "isFlaggedFraud": "is_flagged_fraud",
}
