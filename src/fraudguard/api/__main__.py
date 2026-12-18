"""Lance l'API et l'application : python -m fraudguard.api [--host 0.0.0.0] [--port 8080]."""

from __future__ import annotations

import argparse

import uvicorn

from fraudguard.common.logging_utils import setup_logging


def main() -> None:
    """Point d'entrée (0.0.0.0 permet d'ouvrir l'application depuis un téléphone du même réseau)."""
    setup_logging()
    parser = argparse.ArgumentParser(description="API FraudGuard")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8070)
    args = parser.parse_args()
    uvicorn.run("fraudguard.api.app:app", host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
