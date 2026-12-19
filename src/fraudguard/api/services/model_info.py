"""Informations sur le modèle en production (alias `champion` du registry MLflow).

Lecture par l'API REST de MLflow (pas de dépendance au client Python lourd dans les requêtes),
complétée par la comparaison des expériences écrite par `ml.train` (docs/ml_results.json).
La réponse de MLflow est gardée en cache (60 s, 30 s en cas d'échec) : sans serveur MLflow, chaque
appel attendrait sinon l'échec de connexion (plusieurs secondes) et ralentirait le tableau de bord.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import requests

from fraudguard.common.business_rules import DEFAULT_RULES
from fraudguard.common.config import Settings
from fraudguard.ml.registry import CHAMPION, MODEL_NAME

RESULTS_FILE = Path("docs/ml_results.json")
CACHE_TTL_S = 60
ERROR_TTL_S = 30
_CACHE: dict[str, Any] = {"at": -1e9, "ttl": 0, "data": {}}


def champion_info(settings: Settings) -> dict[str, Any]:
    """Version, métriques et paramètres du champion ; expériences ; règles par défaut."""
    info: dict[str, Any] = {"name": MODEL_NAME, "alias": CHAMPION}
    if time.monotonic() - _CACHE["at"] > _CACHE["ttl"]:
        data = _mlflow_champion(settings.mlflow_tracking_uri.rstrip("/"))
        _CACHE.update(
            at=time.monotonic(), ttl=ERROR_TTL_S if "error" in data else CACHE_TTL_S, data=data
        )
    info.update(_CACHE["data"])
    try:
        info["experiments"] = json.loads(RESULTS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        info["experiments"] = []
    info["default_rules"] = [r.to_dict() for r in DEFAULT_RULES]
    return info


def _mlflow_champion(base: str) -> dict[str, Any]:
    """Version, métriques et paramètres du champion lus dans le registry MLflow."""
    info: dict[str, Any] = {}
    try:
        mv = requests.get(
            f"{base}/api/2.0/mlflow/registered-models/alias",
            params={"name": MODEL_NAME, "alias": CHAMPION},
            timeout=3,
        ).json()["model_version"]
        info.update(
            version=mv["version"],
            run_id=mv.get("run_id"),
            created=mv.get("creation_timestamp"),
            tags={t["key"]: t["value"] for t in mv.get("tags", [])},
        )
        run = requests.get(
            f"{base}/api/2.0/mlflow/runs/get", params={"run_id": mv["run_id"]}, timeout=3
        ).json()["run"]
        info["metrics"] = {m["key"]: m["value"] for m in run["data"].get("metrics", [])}
        info["params"] = {p["key"]: p["value"] for p in run["data"].get("params", [])}
        info["mlflow_url"] = f"{base}/#/models/{MODEL_NAME}"
    except (requests.RequestException, KeyError, ValueError) as exc:
        info["error"] = f"MLflow indisponible : {exc}"
    return info
