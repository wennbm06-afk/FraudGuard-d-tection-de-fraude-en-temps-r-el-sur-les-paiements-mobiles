"""Sessions : ouverture après une connexion réussie (mot de passe ou passkey) et profil exposé."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import Request

from fraudguard.api.core.deps import User, audit
from fraudguard.api.core.security import create_token


def public_user(user: dict[str, Any]) -> dict[str, Any]:
    """Champs du profil sans secret (ni empreinte de mot de passe, ni secret TOTP)."""
    return {k: user.get(k) for k in ("username", "full_name", "role", "account_id", "totp_enabled")}


def public_profile(conn: psycopg.Connection, user: dict[str, Any]) -> dict[str, Any]:
    """Profil exposé au frontend (+ nombre de passkeys)."""
    n = conn.execute("SELECT count(*) AS n FROM passkeys WHERE username = %s", (user["username"],))
    return {**public_user(user), "passkeys": n.fetchone()["n"]}


def open_session(
    conn: psycopg.Connection, user: dict[str, Any], request: Request, details: dict[str, Any]
) -> dict[str, Any]:
    """Fin de connexion réussie (mot de passe ou passkey) : compteurs remis à zéro, audit, jeton."""
    conn.execute(
        """UPDATE users SET last_login = now(), failed_attempts = 0, locked_until = NULL
           WHERE id = %s""",
        (user["id"],),
    )
    me = User(user["username"], user["role"], user["full_name"], user["account_id"])
    audit(conn, me, "LOGIN", details=details, request=request)
    conn.commit()
    return {"token": create_token(user["username"], user["role"]), "user": public_user(user)}
