"""Passkeys : enregistrement (utilisateur connecté), connexion sans mot de passe, gestion.

Connexion en deux temps : `POST /login/options` (défi) puis `POST /login` (signature produite
par l'empreinte, Face ID ou Windows Hello). La passkey vaut double authentification
(possession de l'appareil + biométrie) : le code TOTP n'est pas redemandé.
"""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import User, audit, current_user, db
from fraudguard.api.services import passkeys
from fraudguard.api.services.sessions import open_session

router = APIRouter(prefix="/api/auth/passkeys", tags=["authentification"])


class LoginOptionsIn(BaseModel):
    """Identifiant facultatif (sans : le navigateur propose les passkeys de l'appareil)."""

    username: str | None = Field(default=None, max_length=60)


class CredentialIn(BaseModel):
    """Réponse du navigateur (`navigator.credentials.create/get`) sérialisée en JSON."""

    challenge_id: str = Field(min_length=8, max_length=64)
    credential: dict[str, Any]
    device: str | None = Field(default=None, max_length=60)


@router.post("/login/options")
def login_options(
    body: LoginOptionsIn, request: Request, conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Défi de connexion (même réponse qu'un compte existe ou non : pas d'énumération)."""
    username = (body.username or "").strip() or None
    options = passkeys.authentication_options(conn, request, "login", username)
    conn.commit()
    return options


@router.post("/login")
def login(
    body: CredentialIn, request: Request, conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Vérifie la signature et ouvre une session (jeton signé, 12 h)."""
    try:
        username = passkeys.verify_assertion(
            conn, request, body.challenge_id, "login", body.credential
        )
    except HTTPException:
        audit(conn, None, "LOGIN_PASSKEY_FAILED", request=request)
        conn.commit()  # trace conservée et défi consommé même en cas d'échec (pas de rejeu)
        raise
    user = conn.execute(
        "SELECT *, locked_until > now() AS locked FROM users WHERE username = %s", (username,)
    ).fetchone()
    if not user or not user["active"]:
        raise HTTPException(401, "Compte inconnu ou désactivé")
    if user["locked"]:
        raise HTTPException(423, "Compte verrouillé : réessayez plus tard")
    return open_session(conn, user, request, {"method": "passkey"})


@router.get("")
def list_passkeys(
    user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)
) -> list[dict[str, Any]]:
    """Passkeys de l'utilisateur connecté (jamais la clé publique)."""
    return conn.execute(
        """SELECT id, device, created_at, last_used FROM passkeys
           WHERE username = %s ORDER BY created_at""",
        (user.username,),
    ).fetchall()


@router.post("/register/options")
def register_options(
    request: Request, user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Défi de création d'une passkey sur cet appareil."""
    options = passkeys.registration_options(conn, request, user.username, user.full_name)
    conn.commit()
    return options


@router.post("/register", status_code=201)
def register(
    body: CredentialIn,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Enregistre la passkey créée par le navigateur."""
    created = passkeys.register(
        conn, request, user.username, body.challenge_id, body.credential, body.device
    )
    audit(conn, user, "PASSKEY_ADDED", user.username, {"device": created["device"]}, request)
    conn.commit()
    return created


@router.delete("/{passkey_id}")
def delete_passkey(
    passkey_id: int,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Supprime une passkey (à faire si l'appareil est perdu)."""
    deleted = conn.execute(
        "DELETE FROM passkeys WHERE id = %s AND username = %s RETURNING device",
        (passkey_id, user.username),
    ).fetchone()
    if not deleted:
        raise HTTPException(404, "Passkey introuvable")
    audit(conn, user, "PASSKEY_REMOVED", user.username, {"device": deleted["device"]}, request)
    conn.commit()
    return {"ok": True}
