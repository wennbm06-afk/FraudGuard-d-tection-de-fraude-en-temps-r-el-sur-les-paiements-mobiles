"""Système : santé du service, listes de référence, supervision de la plateforme."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import psycopg
from fastapi import APIRouter, Depends, Request

from fraudguard.api.core.deps import STAFF, User, db, rows
from fraudguard.api.services.supervision import components
from fraudguard.common.reference import CHANNELS, PAYSIM_TYPES, REGIONS

router = APIRouter(prefix="/api", tags=["système"])


@router.get("/health")
def health(request: Request) -> dict[str, Any]:
    """État du service (public, pour les sondes de supervision)."""
    consumer = getattr(request.app.state, "consumer", None)
    return {
        "status": "ok",
        "time": datetime.now(UTC).isoformat(),
        "score_consumer": {
            "alive": bool(consumer and consumer.is_alive()),
            "consumed": consumer.consumed if consumer else 0,
        },
    }


@router.get("/reference")
def reference() -> dict[str, Any]:
    """Listes de valeurs des formulaires (public)."""
    return {"types": PAYSIM_TYPES, "channels": CHANNELS, "regions": REGIONS}


@router.get("/system")
def system_status(
    request: Request, _: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """État de chaque composant et fraîcheur des données."""
    fresh = rows(
        conn,
        """SELECT (SELECT max(received_at) FROM live_scores) AS last_live_score,
                  (SELECT max(scored_ts) FROM fraud_scores) AS last_batch_score,
                  (SELECT max(event_date) FROM kpi_daily) AS last_kpi_day,
                  (SELECT count(*) FROM live_scores) AS live_scores""",
    )
    if not fresh:  # tables Gold pas encore exportées : fraîcheur temps réel seule
        fresh = rows(
            conn,
            "SELECT max(received_at) AS last_live_score, count(*) AS live_scores FROM live_scores",
        )
    return {
        "components": components(request.app.state.settings, request.app.state.consumer),
        "freshness": fresh[0] if fresh else {},
    }
