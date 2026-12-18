"""Notifications push : clé publique VAPID, abonnement et désabonnement d'un appareil, test."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import User, audit, current_user, db
from fraudguard.api.services import push

router = APIRouter(prefix="/api/push", tags=["notifications push"])


class Keys(BaseModel):
    """Clés de chiffrement générées par le navigateur."""

    p256dh: str = Field(min_length=20, max_length=200)
    auth: str = Field(min_length=8, max_length=100)


class SubscriptionIn(BaseModel):
    """Abonnement renvoyé par `pushManager.subscribe()` (`subscription.toJSON()`)."""

    endpoint: str = Field(min_length=12, max_length=1000)
    keys: Keys


class EndpointIn(BaseModel):
    """Appareil à désabonner."""

    endpoint: str = Field(min_length=12, max_length=1000)


@router.get("/key")
def vapid_key() -> dict[str, Any]:
    """Clé publique VAPID (`enabled: false` si le serveur n'a pas de clé configurée)."""
    key = push.public_key()
    return {"enabled": key is not None, "public_key": key}


@router.post("/subscribe", status_code=201)
def subscribe(
    body: SubscriptionIn,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Active les notifications push sur cet appareil."""
    if not push.private_key():
        raise HTTPException(503, "Notifications push non configurées sur le serveur")
    if not push.valid_endpoint(body.endpoint):
        raise HTTPException(422, "Adresse d'abonnement push invalide")
    push.subscribe(conn, user.username, body.model_dump())
    audit(conn, user, "PUSH_SUBSCRIBED", user.username, request=request)
    conn.commit()
    return {"ok": True}


@router.post("/unsubscribe")
def unsubscribe(
    body: EndpointIn, user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Désactive les notifications push sur cet appareil."""
    push.unsubscribe(conn, user.username, body.endpoint)
    conn.commit()
    return {"ok": True}


@router.post("/test")
def test_push(
    user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Envoie une notification de test à tous les appareils de l'utilisateur."""
    devices = push.send(
        conn,
        user.username,
        "FraudGuard",
        "Les notifications sont activées sur cet appareil.",
        url="/",
        tag="test",
    )
    if not devices:
        raise HTTPException(404, "Aucun appareil abonné (ou push non configuré)")
    return {"devices": devices}
