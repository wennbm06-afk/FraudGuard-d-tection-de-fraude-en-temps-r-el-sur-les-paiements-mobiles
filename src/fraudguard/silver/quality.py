"""Validation Great Expectations (API 1.x) des tables Silver, avec Data Docs.

Contexte GX fichier dans quality/gx (suites, définitions de validation, checkpoint) ; les Data
Docs sont générées dans quality/gx/uncommitted/data_docs/. Le script renvoie le code 1 si une
attente marquée `critical` échoue (il bloque alors le DAG Airflow).

    python -m fraudguard.silver.quality
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")  # aucun envoi de statistiques d'usage

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
from great_expectations.checkpoint import UpdateDataDocsAction  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from fraudguard.common.config import get_settings  # noqa: E402
from fraudguard.common.logging_utils import setup_logging  # noqa: E402
from fraudguard.common.pii import PII_COLUMNS  # noqa: E402
from fraudguard.common.reference import PAYSIM_TYPES, REGIONS  # noqa: E402
from fraudguard.common.rules import MAX_AMOUNT  # noqa: E402
from fraudguard.common.spark_session import get_spark  # noqa: E402

logger = logging.getLogger(__name__)

GX_ROOT = Path(__file__).resolve().parents[3] / "quality"
CRITICAL = {"critical": True}
WARNING = {"critical": False}
FRAUD_TYPES_CONDITION = 'type IN ("TRANSFER", "CASH_OUT")'


def transactions_expectations() -> list[gxe.Expectation]:
    """Suite silver.transactions : non-null, unicité, valeurs autorisées, bornes, cohérence."""
    not_null = [
        "transaction_id",
        "event_ts",
        "type",
        "amount",
        "account_key",
        "is_fraud",
        "_source",
    ]
    return [
        *[gxe.ExpectColumnValuesToNotBeNull(column=c, meta=CRITICAL) for c in not_null],
        gxe.ExpectColumnValuesToBeUnique(column="transaction_id", meta=CRITICAL),
        gxe.ExpectColumnValuesToBeInSet(column="type", value_set=PAYSIM_TYPES, meta=CRITICAL),
        gxe.ExpectColumnValuesToBeInSet(column="is_fraud", value_set=[0, 1], meta=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(
            column="amount", min_value=0, max_value=MAX_AMOUNT, meta=CRITICAL
        ),
        gxe.ExpectColumnValuesToMatchRegex(
            column="account_key", regex=r"^[0-9a-f]{64}$", meta=CRITICAL
        ),
        gxe.ExpectColumnValuesToBeInSet(
            column="_source", value_set=["paysim_csv", "kafka_transactions"], meta=CRITICAL
        ),
        # Cohérence des soldes : incohérences connues de PaySim -> avertissement avec `mostly`.
        gxe.ExpectColumnValuesToBeBetween(
            column="new_balance_orig", min_value=0, mostly=0.99, meta=WARNING
        ),
        gxe.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="old_balance_orig",
            column_B="new_balance_orig",
            or_equal=True,
            mostly=0.95,
            row_condition=FRAUD_TYPES_CONDITION,
            condition_parser="spark",
            meta=WARNING,
        ),
        gxe.ExpectColumnValuesToBeInSet(column="location", value_set=REGIONS, meta=WARNING),
    ]


def customers_expectations(columns: list[str]) -> list[gxe.Expectation]:
    """Suite silver.customers : clé unique, référentiels, et AUCUNE colonne PII."""
    return [
        gxe.ExpectColumnValuesToNotBeNull(column="customer_key", meta=CRITICAL),
        gxe.ExpectColumnValuesToBeUnique(column="customer_key", meta=CRITICAL),
        gxe.ExpectColumnValuesToMatchRegex(
            column="customer_key", regex=r"^[0-9a-f]{64}$", meta=CRITICAL
        ),
        gxe.ExpectColumnValuesToBeInSet(column="region", value_set=REGIONS, meta=CRITICAL),
        gxe.ExpectColumnValuesToBeInSet(
            column="segment",
            value_set=["etudiant", "particulier", "premium", "professionnel"],
            meta=CRITICAL,
        ),
        gxe.ExpectColumnValuesToNotBeNull(column="opened_at", meta=CRITICAL),
        # Garde-fou RGPD : le jeu de colonnes ne doit contenir aucune colonne PII.
        gxe.ExpectTableColumnsToMatchSet(
            column_set=[c for c in columns if c not in PII_COLUMNS],
            exact_match=True,
            meta=CRITICAL,
        ),
    ]


def validate(
    spark: SparkSession, tables: dict[str, DataFrame], gx_root: Path = GX_ROOT
) -> tuple[bool, list[str]]:
    """Valide chaque DataFrame (un checkpoint par table, Data Docs mises à jour).

    Renvoie (aucune attente critique en échec, liste des échecs critiques).
    """
    context = gx.get_context(mode="file", project_root_dir=str(gx_root))
    # persist=False : GX ne met pas toute la table en cache (6,3 M de lignes, 2 Go de driver)
    source = context.data_sources.add_or_update_spark(name="silver", persist=False)
    failures: list[str] = []
    for name, df in tables.items():
        expectations = (
            transactions_expectations()
            if name == "transactions"
            else customers_expectations(df.columns)
        )
        asset = next((a for a in source.assets if a.name == name), None) or (
            source.add_dataframe_asset(name=name)
        )
        batch_def = next((b for b in asset.batch_definitions if b.name == "whole"), None) or (
            asset.add_batch_definition_whole_dataframe("whole")
        )
        key = f"silver_{name}"
        # GX 1.3 : pas de add_or_update -> suppression (ordre des dépendances) puis création
        for factory in (context.checkpoints, context.validation_definitions, context.suites):
            try:
                factory.delete(key)
            except Exception:  # noqa: BLE001 - objet absent au premier lancement
                pass
        suite = context.suites.add(gx.ExpectationSuite(name=key, expectations=expectations))
        definition = context.validation_definitions.add(
            gx.ValidationDefinition(name=key, data=batch_def, suite=suite)
        )
        checkpoint = context.checkpoints.add(
            gx.Checkpoint(
                name=key,
                validation_definitions=[definition],
                actions=[UpdateDataDocsAction(name="data_docs")],
                result_format="SUMMARY",
            )
        )
        result = checkpoint.run(batch_parameters={"dataframe": df})
        for vres in result.run_results.values():
            failures += _report(name, vres)
    docs = gx_root / "gx" / "uncommitted" / "data_docs" / "local_site" / "index.html"
    logger.info("Data Docs : %s", docs)
    return not failures, failures


def _report(table: str, vres: Any) -> list[str]:
    """Journalise chaque attente ; renvoie les échecs critiques."""
    failures = []
    for res in vres.results:
        cfg = res.expectation_config
        critical = bool((cfg.meta or {}).get("critical"))
        label = f"{table} : {cfg.type} {cfg.kwargs.get('column', '')}".strip()
        if res.success:
            logger.info("OK   %s", label)
        elif critical:
            failures.append(label)
            logger.error("KO   %s (critique) %s", label, _observed(res))
        else:
            logger.warning("WARN %s %s", label, _observed(res))
    return failures


def _observed(res: Any) -> str:
    r = res.result or {}
    keys = ("unexpected_percent", "unexpected_count", "observed_value")
    return str({k: r[k] for k in keys if k in r})


def main() -> None:
    """Point d'entrée : valide silver.transactions et silver.customers."""
    setup_logging()
    settings = get_settings()
    spark = get_spark("silver-quality", with_kafka=False)
    try:
        tables = {
            name: spark.read.format("delta").load(settings.table_path("silver", name))
            for name in ("transactions", "customers")
        }
        ok, failures = validate(spark, tables)
    finally:
        spark.stop()
    if not ok:
        logger.error("%d attente(s) critique(s) en échec : %s", len(failures), failures)
        sys.exit(1)
    logger.info("Toutes les attentes critiques sont respectées")


if __name__ == "__main__":
    main()
