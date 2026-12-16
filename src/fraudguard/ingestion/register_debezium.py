"""Enregistre (ou met à jour) le connecteur Debezium PostgreSQL de la base bank.

Idempotent : PUT /connectors/<nom>/config crée le connecteur ou remplace sa configuration.
Les identifiants ne figurent pas dans le JSON : Kafka Connect les résout via ${env:...}.

    python -m fraudguard.ingestion.register_debezium
    python -m fraudguard.ingestion.register_debezium --status
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Any

import requests

from fraudguard.common.config import get_settings
from fraudguard.common.logging_utils import setup_logging

logger = logging.getLogger(__name__)

CONNECTOR_FILE = Path(__file__).resolve().parents[3] / "docker" / "connect" / "bank-connector.json"


def load_connector(path: Path = CONNECTOR_FILE) -> dict[str, Any]:
    """Lit la définition du connecteur (nom + config)."""
    return json.loads(path.read_text(encoding="utf-8"))


def register(connect_url: str, connector: dict[str, Any]) -> None:
    """Crée ou met à jour le connecteur."""
    name = connector["name"]
    resp = requests.put(
        f"{connect_url}/connectors/{name}/config", json=connector["config"], timeout=30
    )
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"Échec d'enregistrement ({resp.status_code}) : {resp.text}")
    logger.info("Connecteur %s %s", name, "créé" if resp.status_code == 201 else "mis à jour")


def get_status(connect_url: str, name: str) -> dict[str, Any]:
    """État du connecteur et de ses tâches."""
    resp = requests.get(f"{connect_url}/connectors/{name}/status", timeout=10)
    resp.raise_for_status()
    return resp.json()


def wait_running(connect_url: str, name: str, timeout_s: float = 90) -> dict[str, Any]:
    """Attend que le connecteur et toutes ses tâches soient RUNNING."""
    deadline = time.monotonic() + timeout_s
    status: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            status = get_status(connect_url, name)
        except requests.HTTPError:
            time.sleep(2)
            continue
        states = [status["connector"]["state"]] + [t["state"] for t in status.get("tasks", [])]
        if "FAILED" in states:
            trace = next(
                (t.get("trace", "") for t in status.get("tasks", []) if t.get("trace")), ""
            )
            raise RuntimeError(f"Connecteur en échec : {states}\n{trace[:2000]}")
        if status.get("tasks") and all(s == "RUNNING" for s in states):
            return status
        time.sleep(2)
    raise TimeoutError(f"Connecteur {name} pas RUNNING après {timeout_s} s : {status}")


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée."""
    setup_logging()
    parser = argparse.ArgumentParser(description="Enregistrement du connecteur Debezium bank")
    parser.add_argument("--status", action="store_true", help="affiche seulement l'état")
    parser.add_argument("--file", type=Path, default=CONNECTOR_FILE)
    args = parser.parse_args(argv)

    connect_url = get_settings().connect_url
    connector = load_connector(args.file)
    if not args.status:
        register(connect_url, connector)
    status = wait_running(connect_url, connector["name"])
    logger.info(
        "État : connecteur=%s, tâches=%s",
        status["connector"]["state"],
        [t["state"] for t in status["tasks"]],
    )


if __name__ == "__main__":
    main()
