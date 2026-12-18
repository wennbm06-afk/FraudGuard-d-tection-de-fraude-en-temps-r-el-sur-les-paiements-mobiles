"""Couche speed : scoring temps réel du topic `transactions`.

Pour chaque micro-batch (foreachBatch) :
1. règles (common/rules.py) et pseudonymisation via silver.transactions.process() ;
2. features (common/features.py) avec l'historique récent de silver.transactions ;
3. scoring par le modèle `models:/fraudguard-model@champion`, rechargé si l'alias change ;
4. règles métier (common/business_rules.py) -> décision APPROVE / REVIEW / BLOCK ;
   tous les scores sur `fraud_scores_live`, alertes (REVIEW ou BLOCK) sur `fraud_alerts` ;
5. MERGE dans gold/fraud_scores (score_source = 'speed') ;
6. latence de bout en bout (scored_ts - event_ts) exposée à Prometheus (port 8001).

    python -m fraudguard.speed.score_stream --timeout 300
"""

from __future__ import annotations

import argparse
import logging
import time

from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraudguard.common.business_rules import APPROVE, load_rules, load_watchlists
from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.features import (
    add_customer_features,
    add_static_features,
    add_window_features_streaming,
    recent_history,
)
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.rules import parse_kafka_transactions
from fraudguard.common.spark_session import get_spark
from fraudguard.ml.explain import build_explainer
from fraudguard.ml.registry import configure_mlflow
from fraudguard.ml.scoring import champion_version, load_champion, merge_scores, score
from fraudguard.silver.transactions import process

logger = logging.getLogger(__name__)

LATENCY = Histogram(
    "fraudguard_scoring_latency_seconds",
    "Latence de bout en bout event_ts -> scored_ts",
    buckets=(0.5, 1, 2, 3, 4, 5, 7.5, 10, 15, 30, 60),
)
LATENCY_P50 = Gauge("fraudguard_scoring_latency_p50_seconds", "Latence p50 du dernier micro-batch")
LATENCY_P95 = Gauge("fraudguard_scoring_latency_p95_seconds", "Latence p95 du dernier micro-batch")
BATCH_DURATION = Gauge("fraudguard_microbatch_duration_seconds", "Durée du dernier micro-batch")
SCORED = Counter("fraudguard_scored_total", "Transactions scorées")
ALERTS = Counter("fraudguard_alerts_total", "Alertes de fraude émises")

MODEL_REFRESH_S = 60


class SpeedScorer:
    """État du job : modèle courant, référentiel en cache, chemins."""

    def __init__(self, spark: SparkSession, settings: Settings, salt: str) -> None:
        self.spark = spark
        self.settings = settings
        self.salt = salt
        self.loaded = load_champion()
        self.rules_dsn = settings.pg_dsn(settings.pg_analytics_db)
        self.rules = load_rules(self.rules_dsn)
        self.lists = load_watchlists(self.rules_dsn)
        self.reference = (
            spark.read.format("delta")
            .load(settings.table_path("gold", "features"))
            .sample(fraction=0.1, seed=7)
            .limit(50_000)
            .cache()
        )
        self.explainer = build_explainer(
            self.loaded.model, self.reference, self.loaded.with_balance
        )
        self.last_check = time.monotonic()
        read = lambda layer, t: spark.read.format("delta").load(settings.table_path(layer, t))  # noqa: E731
        self.silver_tx_path = settings.table_path("silver", "transactions")
        self.accounts = read("silver", "accounts").cache()
        self.customers = read("silver", "customers").cache()
        self.scores_path = settings.table_path("gold", "fraud_scores")

    def maybe_reload_model(self) -> None:
        """Recharge les règles métier, et le modèle si l'alias champion a changé."""
        if time.monotonic() - self.last_check < MODEL_REFRESH_S:
            return
        self.last_check = time.monotonic()
        self.rules = load_rules(self.rules_dsn)
        self.lists = load_watchlists(self.rules_dsn)
        version = champion_version()
        if version != self.loaded.version:
            logger.info("Alias champion : %s -> %s, rechargement", self.loaded.version, version)
            self.loaded = load_champion()
            self.explainer = build_explainer(
                self.loaded.model, self.reference, self.loaded.with_balance
            )

    def _publish(self, df: DataFrame, topic: str) -> None:
        """Écriture batch Kafka (clé = compte pseudonymisé, valeur = JSON)."""
        (
            df.write.format("kafka")
            .option("kafka.bootstrap.servers", self.settings.kafka_bootstrap)
            .option("topic", topic)
            .save()
        )

    def handle(self, batch: DataFrame, batch_id: int) -> None:
        """Traitement d'un micro-batch Kafka."""
        start = time.monotonic()
        self.maybe_reload_model()
        raw = batch.select(
            F.col("value").cast("string").alias("value"),
            F.lit("kafka_transactions").alias("_source"),
        )
        tx = process(parse_kafka_transactions(raw), self.salt).transactions.cache()
        if tx.isEmpty():
            tx.unpersist()
            return
        silver = self.spark.read.format("delta").load(self.silver_tx_path)
        history = recent_history(silver, tx)
        lo = tx.agg(F.min("event_ts")).first()[0]
        seen = (
            silver.where(F.col("event_ts") < lo)
            .select("account_key", "dest_key")
            .join(tx.select("account_key").distinct(), "account_key", "left_semi")
        )
        static = add_static_features(tx)
        windowed = add_window_features_streaming(
            static, add_static_features(history), seen_pairs=seen
        )
        features = add_customer_features(windowed, self.accounts, self.customers)
        scores = score(
            features, self.loaded, "speed", self.rules, self.lists, self.explainer
        ).cache()

        # Tous les scores -> topic des scores (décision) ; décision REVIEW ou BLOCK -> alertes.
        message = scores.select(
            F.col("account_key").alias("key"),
            F.to_json(
                F.struct(
                    "transaction_id",
                    "account_key",
                    "dest_key",
                    "event_ts",
                    "type",
                    "amount",
                    "channel",
                    "location",
                    "score",
                    "prediction",
                    "decision",
                    "decision_reason",
                    "rule_hits",
                    "top_factors",
                    "model_version",
                    "scored_ts",
                )
            ).alias("value"),
            F.col("decision"),
        )
        self._publish(message.drop("decision"), self.settings.topic_scores)
        is_alert = F.col("decision") != F.lit(APPROVE)
        n_alerts = scores.where(is_alert).count()
        if n_alerts:
            self._publish(message.where(is_alert).drop("decision"), self.settings.topic_alerts)
            ALERTS.inc(n_alerts)

        latencies = [
            r[0]
            for r in scores.select(
                (F.col("scored_ts").cast("double") - F.col("event_ts").cast("double")).alias("l")
            ).collect()
        ]
        merge_scores(self.spark, scores, self.scores_path)
        for value in latencies:
            LATENCY.observe(value)
        latencies.sort()
        p50 = latencies[len(latencies) // 2]
        p95 = latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))]
        LATENCY_P50.set(p50)
        LATENCY_P95.set(p95)
        SCORED.inc(len(latencies))
        BATCH_DURATION.set(time.monotonic() - start)
        logger.info(
            "Micro-batch %d : %d scorées, %d alertes, latence p50=%.2fs p95=%.2fs (durée %.1fs)",
            batch_id, len(latencies), n_alerts, p50, p95, time.monotonic() - start,
        )  # fmt: skip
        scores.unpersist()
        tx.unpersist()


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Scoring temps réel")
    parser.add_argument("--timeout", type=float, default=None)
    parser.add_argument("--trigger-seconds", type=int, default=1)
    parser.add_argument("--metrics-port", type=int, default=8001)
    parser.add_argument("--starting-offsets", default="latest")
    args = parser.parse_args(argv)

    configure_mlflow(settings)
    if args.metrics_port:
        start_http_server(args.metrics_port)
    spark = get_spark("speed-scoring")
    try:
        scorer = SpeedScorer(spark, settings, get_pii_salt())
        stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", settings.topic_transactions)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", "5000")
            .option("failOnDataLoss", "false")
            .load()
        )
        query = (
            stream.writeStream.foreachBatch(scorer.handle)
            .option("checkpointLocation", settings.checkpoint_path("speed_scoring"))
            .trigger(processingTime=f"{args.trigger_seconds} seconds")
            .queryName("speed_scoring")
            .start()
        )
        deadline = time.monotonic() + args.timeout if args.timeout else None
        while query.isActive and (deadline is None or time.monotonic() < deadline):
            query.awaitTermination(10)
        if query.isActive:
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
