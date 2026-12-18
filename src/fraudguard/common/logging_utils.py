"""Configuration homogène du module logging pour les scripts FraudGuard."""

from __future__ import annotations

import logging
import os
import sys


def setup_logging(level: str | None = None) -> None:
    """Configure le logging racine (niveau via LOG_LEVEL, INFO par défaut)."""
    # Console Windows : forcer l'UTF-8 pour les accents des messages.
    for stream in (sys.stdout, sys.stderr):  # stdout : MLflow y écrit des emojis
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    logging.basicConfig(
        level=(level or os.getenv("LOG_LEVEL", "INFO")).upper(),
        format="%(asctime)s %(levelname)-7s %(name)s : %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
