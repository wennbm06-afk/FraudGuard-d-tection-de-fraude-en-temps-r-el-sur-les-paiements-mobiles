"""Supervision applicative : état de chaque composant de la plateforme.

Sondes simples et rapides (2-3 s maximum) : HTTP pour MLflow, MinIO et les métriques Prometheus
des jobs (couche speed, producteur), métadonnées Kafka (messages par topic, retard du
consommateur de l'API). Les URL des métriques sont configurables (exécution en conteneur).
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import Any

import requests
from confluent_kafka import Consumer, TopicPartition

from fraudguard.common.config import Settings

SPEED_METRICS = {
    "fraudguard_scored_total": "scored",
    "fraudguard_alerts_total": "alerts",
    "fraudguard_scoring_latency_p50_seconds": "latency_p50_s",
    "fraudguard_scoring_latency_p95_seconds": "latency_p95_s",
    "fraudguard_microbatch_duration_seconds": "microbatch_s",
}
PRODUCER_METRICS = {
    "fraudguard_producer_actual_rate": "rate",
    "fraudguard_producer_messages_total": "sent",
    "fraudguard_producer_errors_total": "errors",
}


def probe_http(
    name: str, url: str, parse: Callable[[str], dict[str, Any]] | None = None
) -> dict[str, Any]:
    """Interroge une URL : statut ok/down, temps de réponse et contenu analysé."""
    start = time.perf_counter()
    try:
        r = requests.get(url, timeout=2)
    except requests.RequestException as exc:
        return {"name": name, "status": "down", "detail": type(exc).__name__}
    ms = round((time.perf_counter() - start) * 1000)
    if r.status_code >= 400:
        return {"name": name, "status": "down", "detail": f"HTTP {r.status_code}", "ms": ms}
    return {"name": name, "status": "ok", "ms": ms, **(parse(r.text) if parse else {})}


def parse_metrics(text: str, names: dict[str, str]) -> dict[str, Any]:
    """Extrait quelques métriques d'une page Prometheus (somme sur les labels)."""
    values: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        for metric, key in names.items():
            if line.startswith((metric + " ", metric + "{")):
                values[key] = values.get(key, 0.0) + float(line.rsplit(" ", 1)[1])
    return {"metrics": values}


def probe_kafka(settings: Settings) -> dict[str, Any]:
    """Messages par topic et retard du consommateur de l'API sur `fraud_scores_live`."""
    topics = [settings.topic_transactions, settings.topic_scores, settings.topic_alerts]
    start = time.perf_counter()
    consumer = Consumer(
        {"bootstrap.servers": settings.kafka_bootstrap, "group.id": "fraudguard-api"}
    )
    try:
        meta = consumer.list_topics(timeout=3)
        out: dict[str, Any] = {}
        for topic in topics:
            if topic not in meta.topics:
                out[topic] = {"messages": None}
                continue
            parts = [TopicPartition(topic, p) for p in meta.topics[topic].partitions]
            total = sum(consumer.get_watermark_offsets(tp, timeout=3)[1] for tp in parts)
            out[topic] = {"messages": total, "partitions": len(parts)}
        lag = None
        if settings.topic_scores in meta.topics:
            parts = [
                TopicPartition(settings.topic_scores, p)
                for p in meta.topics[settings.topic_scores].partitions
            ]
            committed = consumer.committed(parts, timeout=3)
            lag = sum(
                max(consumer.get_watermark_offsets(tp, timeout=3)[1] - max(c.offset, 0), 0)
                for tp, c in zip(parts, committed, strict=True)
            )
        ms = round((time.perf_counter() - start) * 1000)
        return {"name": "Kafka", "status": "ok", "ms": ms, "topics": out, "api_consumer_lag": lag}
    except Exception as exc:  # noqa: BLE001 - état remonté tel quel à l'écran
        return {"name": "Kafka", "status": "down", "detail": str(exc)[:120]}
    finally:
        consumer.close()


def components(settings: Settings, consumer: Any) -> list[dict[str, Any]]:  # noqa: ANN401
    """État de tous les composants, dans l'ordre d'affichage."""
    speed_url = os.getenv("SPEED_METRICS_URL", "http://127.0.0.1:8001/metrics")
    producer_url = os.getenv("PRODUCER_METRICS_URL", "http://127.0.0.1:8000/metrics")
    return [
        {"name": "PostgreSQL (analytics)", "status": "ok"},
        probe_kafka(settings),
        probe_http("MLflow", settings.mlflow_tracking_uri.rstrip("/") + "/health"),
        probe_http("MinIO (lakehouse)", settings.minio_endpoint.rstrip("/") + "/minio/health/live"),
        probe_http("Couche speed (scoring)", speed_url, lambda t: parse_metrics(t, SPEED_METRICS)),
        probe_http("Producteur Kafka", producer_url, lambda t: parse_metrics(t, PRODUCER_METRICS)),
        {
            "name": "Consommateur des scores (API)",
            "status": "ok" if consumer.is_alive() else "down",
            "metrics": {"consumed": consumer.consumed},
        },
    ]
