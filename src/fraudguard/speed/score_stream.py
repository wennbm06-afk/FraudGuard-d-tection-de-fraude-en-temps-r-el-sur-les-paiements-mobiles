"""Couche speed : scoring temps réel du topic `transactions`.

Flux 1, décision (chaque seconde). Aucune lecture ni écriture Delta sur ce chemin :
1. règles (common/rules.py) et pseudonymisation via common/silver.process() ;
2. features (common/features.py) avec l'historique récent gardé en mémoire (speed/state.py) ;
3. scoring par le modèle `models:/fraudguard-model@champion`, rechargé si l'alias change ;
4. règles métier (common/business_rules.py) -> décision APPROVE / REVIEW / BLOCK ;
   tous les scores sur `fraud_scores_live`, alertes (REVIEW ou BLOCK) sur `fraud_alerts` ;
5. latence de bout en bout (scored_ts - event_ts) exposée à Prometheus (port 8001).

Flux 2, conservation (toutes les 5 min) : `fraud_scores_live` -> MERGE dans gold/fraud_scores
(score_source = 'speed'). Kafka garde les scores entre-temps : rien n'est perdu en cas d'arrêt.

    python -m fraudguard.speed.score_stream --timeout 300
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType, StructType

from fraudguard.common.business_rules import APPROVE, load_rules, load_watchlists
from fraudguard.common.config import Settings, get_pii_salt, get_settings
from fraudguard.common.features import (
    add_customer_features,
    add_static_features,
    add_window_features_streaming,
    pair_index,
)
from fraudguard.common.logging_utils import setup_logging
from fraudguard.common.rules import parse_kafka_transactions
from fraudguard.common.schemas import TRANSACTION_SCHEMA
from fraudguard.common.silver import process
from fraudguard.common.spark_session import PROJECT_ROOT, get_spark
from fraudguard.ml.explain import build_explainer
from fraudguard.ml.registry import configure_mlflow
from fraudguard.ml.scoring import champion_version, load_champion, merge_scores, score
from fraudguard.speed.state import HISTORY, BeneficiaryIndex, LocalTable, RecentTransactions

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
PERSIST_SECONDS = 300
WARM_UP_RUNS = 15  # la JVM n'atteint son régime qu'après une dizaine d'exécutions
RAW_SCHEMA = StructType().add("value", StringType()).add("_source", StringType())
PAIR_SCHEMA = StructType().add("account_key", StringType()).add("dest_key", StringType())
SCORE_MESSAGE = (
    "transaction_id string, account_key string, dest_key string, event_ts timestamp, type string, "
    "amount double, channel string, location string, is_fraud int, score double, prediction int, "
    "decision string, decision_reason string, rule_hits array<string>, top_factors array<string>, "
    "model_version string, scored_ts timestamp"
)
MESSAGE_FIELDS = [f.strip().split(" ")[0] for f in SCORE_MESSAGE.split(", ")]


def _utc(value: datetime) -> datetime:
    """PySpark renvoie des dates naïves en heure locale : conversion en UTC."""
    return value.astimezone(UTC)


def _json(value: Any) -> str:
    if isinstance(value, datetime):
        return _utc(value).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(type(value).__name__)


class SpeedScorer:
    """État du job : modèle courant, référentiel, bénéficiaires connus et dernière heure."""

    def __init__(self, spark: SparkSession, settings: Settings, salt: str) -> None:
        self.spark = spark
        self.settings = settings
        self.salt = salt
        self.loaded = load_champion()
        self.rules_dsn = settings.pg_dsn(settings.pg_analytics_db)
        self.rules = load_rules(self.rules_dsn)
        self.lists = load_watchlists(self.rules_dsn)
        self.producer = Producer(
            {"bootstrap.servers": settings.kafka_bootstrap, "enable.idempotence": True}
        )
        self.explainer = self._explainer()
        self.last_check = time.monotonic()
        self._load_reference()
        self._load_history()
        self._build_plans()

    def _explainer(self):  # noqa: ANN202
        reference = (
            self.spark.read.format("delta")
            .load(self.settings.table_path("gold", "features"))
            .sample(fraction=0.1, seed=7)
            .limit(50_000)
        )
        return build_explainer(self.loaded.model, reference, self.loaded.with_balance)

    def _load_reference(self) -> None:
        """Comptes et clients (Silver CDC) en mémoire, indexés par clé."""

        def table(name: str, key: str, columns: list[str]):  # noqa: ANN202
            df = self.spark.read.format("delta").load(self.settings.table_path("silver", name))
            df = df.select(key, *columns)
            return df.schema, {r[key]: r for r in df.collect()}

        self.account_schema, self.accounts = table(
            "accounts", "account_key", ["customer_key", "daily_limit", "status"]
        )
        self.customer_schema, self.customers = table(
            "customers", "customer_key", ["segment", "region", "opened_at"]
        )

    def _load_history(self) -> None:
        """Bénéficiaires connus (tout Silver) et transactions de la dernière heure."""
        silver = self.spark.read.format("delta").load(
            self.settings.table_path("silver", "transactions")
        )
        index = pair_index(silver).toPandas()
        self.index = BeneficiaryIndex(index["pair"].to_numpy(), index["ms"].to_numpy())
        since = datetime.now(UTC) - HISTORY
        self.recent = RecentTransactions(silver.where(F.col("event_ts") >= F.lit(since)).collect())
        logger.info(
            "Index des bénéficiaires connus : %d transactions, %d couples",
            len(index), len(self.index),
        )  # fmt: skip

    def maybe_reload_model(self) -> None:
        """Recharge les règles métier, et le modèle si l'alias champion a changé."""
        if time.monotonic() - self.last_check < MODEL_REFRESH_S:
            return
        self.last_check = time.monotonic()
        self.recent.prune(datetime.now())  # noqa: DTZ005 - dates naïves locales de PySpark
        rules, lists = load_rules(self.rules_dsn), load_watchlists(self.rules_dsn)
        changed = (rules, lists) != (self.rules, self.lists)
        self.rules, self.lists = rules, lists
        version = champion_version()
        if version != self.loaded.version:
            logger.info("Alias champion : %s -> %s, rechargement", self.loaded.version, version)
            self.loaded = load_champion()
            self.explainer = self._explainer()
            changed = True
        if changed:
            self._build_plans()

    def _build_plans(self) -> None:
        """Décrit une seule fois les deux requêtes ; refait si les règles ou le modèle changent."""
        spark = self.spark
        self.t_raw = LocalTable(spark, "raw", RAW_SCHEMA)
        clean = process(parse_kafka_transactions(self.t_raw.frame), self.salt).transactions
        # Une seule requête : transaction, empreinte du couple et date en ms
        self.clean_plan = clean.select(
            F.struct(*clean.columns).alias("tx"),
            F.xxhash64("account_key", "dest_key").alias("pair"),
            (F.col("event_ts").cast("double") * 1000).cast("long").alias("ms"),
        )
        self.t_batch = LocalTable(spark, "batch", clean.schema)
        self.t_history = LocalTable(spark, "history", clean.schema)
        self.t_seen = LocalTable(spark, "seen", PAIR_SCHEMA)
        self.t_accounts = LocalTable(spark, "accounts", self.account_schema)
        self.t_customers = LocalTable(spark, "customers", self.customer_schema)
        windowed = add_window_features_streaming(
            add_static_features(self.t_batch.frame),
            add_static_features(self.t_history.frame),
            seen_pairs=self.t_seen.frame,
        )
        features = add_customer_features(
            windowed, F.broadcast(self.t_accounts.frame), F.broadcast(self.t_customers.frame)
        )
        self.score_plan = score(
            features, self.loaded, "speed", self.rules, self.lists, self.explainer
        )

    @staticmethod
    def _run(plan: DataFrame) -> list[Row]:
        """Exécute un plan préparé. `select("*")` : nouvelle exécution, aucun résultat réutilisé."""
        return plan.select("*").collect()

    def score_messages(self, values: list[str]) -> tuple[list[Row], list[Row], list[Row]]:
        """Messages Kafka -> (transactions nettoyées, couples avec date, scores décidés)."""
        self.t_raw.fill((v, "kafka_transactions") for v in values)
        found = self._run(self.clean_plan)
        if not found:
            return [], [], []
        rows = [r["tx"] for r in found]
        start_ms = min(r["ms"] for r in found)
        keys = {r["account_key"] for r in rows}
        accounts = [self.accounts[k] for k in keys if k in self.accounts]
        owners = {a["customer_key"] for a in accounts}
        self.t_batch.fill(rows)
        self.t_history.fill(self.recent.before(rows))
        self.t_seen.fill(
            {
                (r["tx"]["account_key"], r["tx"]["dest_key"])
                for r in found
                if self.index.seen(r["pair"], start_ms)
            }
        )
        self.t_accounts.fill(accounts)
        self.t_customers.fill(self.customers[k] for k in owners if k in self.customers)
        return rows, found, self._run(self.score_plan)

    def warm_up(self) -> None:
        """Quelques scorings à blanc (compilation Spark) : le premier paiement réel n'attend pas."""
        message = dict.fromkeys(TRANSACTION_SCHEMA.fieldNames())
        message.update(
            transaction_id=str(uuid.uuid4()),
            event_ts=_json(datetime.now(UTC)),
            type="TRANSFER",
            amount=100.0,
            name_orig="C1",
            name_dest="C2",
            account_id="ACC-0000000",
            old_balance_orig=100.0,
            new_balance_orig=0.0,
            old_balance_dest=0.0,
            new_balance_dest=100.0,
            is_fraud=0,
            is_flagged_fraud=0,
            channel="app",
            location="Casablanca-Settat",
        )
        for _ in range(WARM_UP_RUNS):
            start = time.monotonic()
            scores = self.score_messages([json.dumps(message)])[2]
            logger.info("Préchauffage : %d score en %.1f s", len(scores), time.monotonic() - start)

    def _publish(self, rows: list[Row], scored_ts: datetime) -> int:
        """Scores -> `fraud_scores_live` ; REVIEW et BLOCK -> `fraud_alerts`. Nombre d'alertes."""
        alerts = 0
        for row in rows:
            message = {f: row[f] for f in MESSAGE_FIELDS if row[f] is not None}
            message["scored_ts"] = scored_ts
            value = json.dumps(message, default=_json)
            topics = [self.settings.topic_scores]
            if row["decision"] != APPROVE:
                topics.append(self.settings.topic_alerts)
                alerts += 1
            for topic in topics:
                self.producer.produce(topic, key=row["account_key"], value=value)
        if self.producer.flush(30):
            raise RuntimeError("Kafka n'a pas acquitté tous les scores : micro-batch rejoué")
        return alerts

    def handle(self, batch: DataFrame, batch_id: int) -> None:
        """Traitement d'un micro-batch Kafka."""
        start = time.monotonic()
        values = [r["value"] for r in batch.select(F.col("value").cast("string")).collect()]
        if not values:
            return
        rows, found, scores = self.score_messages(values)
        if not rows:
            return
        scored_ts = datetime.now(UTC)  # décision réellement disponible
        n_alerts = self._publish(scores, scored_ts)
        self.recent.add(rows)
        for item in found:
            self.index.add(item["pair"], item["ms"])

        latencies = sorted((scored_ts - _utc(r["event_ts"])).total_seconds() for r in scores)
        for value in latencies:
            LATENCY.observe(value)
        p50 = latencies[len(latencies) // 2]
        p95 = latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))]
        LATENCY_P50.set(p50)
        LATENCY_P95.set(p95)
        SCORED.inc(len(latencies))
        ALERTS.inc(n_alerts)
        BATCH_DURATION.set(time.monotonic() - start)
        logger.info(
            "Micro-batch %d : %d scorées, %d alertes, latence p50=%.2fs p95=%.2fs (durée %.1fs)",
            batch_id, len(latencies), n_alerts, p50, p95, time.monotonic() - start,
        )  # fmt: skip
        self.maybe_reload_model()  # après la décision, jamais avant


def local_checkpoint(job: str) -> str:
    """Point de reprise sur le disque local : deux écritures S3 de moins par décision.

    `SPEED_CHECKPOINT_DIR` le déplace (volume partagé si le job change de machine).
    """
    root = os.getenv("SPEED_CHECKPOINT_DIR") or str(PROJECT_ROOT / "data" / "checkpoints")
    return (Path(root).resolve() / job).as_uri()


def make_persister(spark: SparkSession, path: str):  # noqa: ANN201
    """foreachBatch du flux 2 : scores publiés -> MERGE dans gold/fraud_scores."""

    def persist(batch: DataFrame, batch_id: int) -> None:
        scores = (
            batch.select(F.from_json(F.col("value").cast("string"), SCORE_MESSAGE).alias("m"))
            .select("m.*")
            .where("transaction_id IS NOT NULL")
            .dropDuplicates(["transaction_id"])  # publication at-least-once
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("score_source", F.lit("speed"))
            .cache()
        )
        dates = {r[0] for r in scores.select("event_date").distinct().collect()}
        if dates:
            merge_scores(batch.sparkSession, scores, path, dates=dates)
            logger.info("Conservation %d : %d scores dans Delta", batch_id, scores.count())
        scores.unpersist()

    return persist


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
    spark = get_spark("speed-scoring")
    # Micro-batchs de quelques lignes : moins de tâches, pas de replanification adaptative
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.codegen.wholeStage", "false")  # compiler coûte plus que calculer
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "4")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    try:
        scorer = SpeedScorer(spark, settings, get_pii_salt())
        scorer.warm_up()

        def kafka(topic: str, offsets: str) -> DataFrame:
            return (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", offsets)
                .option("maxOffsetsPerTrigger", "5000")
                .option("failOnDataLoss", "false")
                .load()
            )

        query = (
            kafka(settings.topic_transactions, args.starting_offsets)
            .writeStream.foreachBatch(scorer.handle)
            .option("checkpointLocation", local_checkpoint("speed_scoring"))
            .trigger(processingTime=f"{args.trigger_seconds} seconds")
            .queryName("speed_scoring")
            .start()
        )

        def persist(**trigger: Any) -> StreamingQuery:
            return (
                kafka(settings.topic_scores, "earliest")
                .writeStream.foreachBatch(
                    make_persister(spark, settings.table_path("gold", "fraud_scores"))
                )
                .option("checkpointLocation", settings.checkpoint_path("speed_persistence"))
                .trigger(**trigger)
                .queryName("speed_persistence")
                .start()
            )

        persist(availableNow=True).awaitTermination()  # rattrapage avant d'annoncer « prêt »
        persistence = persist(processingTime=f"{PERSIST_SECONDS} seconds")
        if args.metrics_port:  # port ouvert = service prêt (attendu par `tasks.ps1 demo`)
            start_http_server(args.metrics_port)
        logger.info("Scoring temps réel prêt")
        deadline = time.monotonic() + args.timeout if args.timeout else None
        last_batch = -1
        while query.isActive and (deadline is None or time.monotonic() < deadline):
            query.awaitTermination(10)
            progress = query.lastProgress
            if progress and progress["numInputRows"] and progress["batchId"] != last_batch:
                last_batch = progress["batchId"]
                logger.info("Micro-batch %s, détail en ms : %s", last_batch, progress["durationMs"])
            if not persistence.isActive:
                raise RuntimeError(f"Flux de conservation arrêté : {persistence.exception()}")
        for running in (query, persistence):
            if running.isActive:
                running.stop()
        if query.exception():
            raise RuntimeError(str(query.exception()))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
