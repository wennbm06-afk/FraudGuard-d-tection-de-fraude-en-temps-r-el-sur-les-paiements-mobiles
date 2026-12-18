"""Assemblage de l'application FraudGuard : API REST (FastAPI) + interface web/mobile (PWA).

Organisation du backend (`fraudguard.api`) :
    core/      socle technique : sécurité (mots de passe, jetons, TOTP), dépendances FastAPI
    db/        schéma PostgreSQL `analytics` (tables applicatives, migrations, comptes initiaux)
    services/  logique métier sans HTTP : temps réel, dossiers, paiements, risque, supervision…
    routers/   points d'entrée HTTP, un fichier par domaine fonctionnel

Le frontend (dossier `frontend/` à la racine du dépôt) est servi tel quel : HTML, CSS et modules
JavaScript, sans étape de compilation.

Trois rôles contrôlés par jeton signé : admin, analyst (équipe risque), client (application mobile).
Aucune donnée personnelle n'est exposée à l'équipe risque (clés pseudonymisées, comme en Gold).

    python -m fraudguard.api            # http://127.0.0.1:8070 , documentation : /docs
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from confluent_kafka import Producer
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from fraudguard.api.routers import (
    accounts,
    admin,
    auth,
    cases,
    client,
    dashboard,
    passkeys,
    push,
    reports,
    system,
    transactions,
    watchlists,
)
from fraudguard.api.services.realtime import AlertHub, ScoreConsumer
from fraudguard.common.config import get_settings
from fraudguard.gold.serving import ensure_database

logger = logging.getLogger(__name__)

# Dossier du frontend : <racine du dépôt>/frontend (surcharge possible, ex. dans l'image Docker)
FRONTEND_DIR = Path(os.getenv("FRONTEND_DIR", Path(__file__).resolve().parents[3] / "frontend"))

ROUTERS = (
    auth,
    passkeys,
    push,
    dashboard,
    transactions,
    cases,
    accounts,
    watchlists,
    reports,
    system,
    admin,
    client,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Démarrage : schéma applicatif, consommateur des scores temps réel, producteur Kafka."""
    settings = get_settings()
    try:
        ensure_database(settings)
    except psycopg.Error as exc:
        logger.error("PostgreSQL indisponible : %s", exc)
    hub = AlertHub()
    hub.bind(asyncio.get_running_loop())
    consumer = ScoreConsumer(settings, hub)
    consumer.start()
    app.state.settings = settings
    app.state.hub = hub
    app.state.consumer = consumer
    app.state.producer = Producer(
        {"bootstrap.servers": settings.kafka_bootstrap, "enable.idempotence": True, "acks": "all"}
    )
    try:
        yield
    finally:
        consumer.stop()
        app.state.producer.flush(5)


app = FastAPI(
    title="FraudGuard API",
    version="2.2.0",
    description=(
        "Détection de fraude en temps réel : décisions (modèle ML + règles métier), dossiers "
        "d'enquête, historique, administration. Authentification : `POST /api/auth/login`, "
        "puis en-tête `Authorization: Bearer <jeton>` ; connexion par passkey : "
        "`POST /api/auth/passkeys/login`."
    ),
    lifespan=lifespan,
)
for module in ROUTERS:
    app.include_router(module.router)


# --------------------------------------------------------------------------- frontend (PWA)
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="frontend")


@app.get("/sw.js", include_in_schema=False)
def service_worker() -> FileResponse:
    """Service worker servi à la racine (sa portée couvre toute l'application)."""
    return FileResponse(FRONTEND_DIR / "sw.js", media_type="application/javascript")


@app.get("/manifest.webmanifest", include_in_schema=False)
def manifest() -> FileResponse:
    """Manifeste PWA (installation sur l'écran d'accueil du téléphone)."""
    return FileResponse(
        FRONTEND_DIR / "manifest.webmanifest", media_type="application/manifest+json"
    )


@app.get("/", include_in_schema=False)
@app.get("/app/{path:path}", include_in_schema=False)
def index(path: str = "") -> FileResponse:
    """Application monopage : le routage des écrans se fait côté navigateur."""
    return FileResponse(FRONTEND_DIR / "index.html")
