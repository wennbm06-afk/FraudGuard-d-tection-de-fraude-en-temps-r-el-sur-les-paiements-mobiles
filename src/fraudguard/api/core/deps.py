"""Dépendances FastAPI : connexion PostgreSQL, utilisateur authentifié, rôles, journal d'audit."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import psycopg
from fastapi import Depends, HTTPException, Request, status
from psycopg.rows import dict_row

from fraudguard.api.core.security import decode_token
from fraudguard.common.config import Settings


@dataclass(frozen=True)
class User:
    """Utilisateur authentifié."""

    username: str
    role: str
    full_name: str
    account_id: str | None


def settings_dep(request: Request) -> Settings:
    """Configuration partagée."""
    return request.app.state.settings


def db(settings: Settings = Depends(settings_dep)) -> Iterator[psycopg.Connection]:
    """Connexion à la base de service (une par requête)."""
    try:
        conn = psycopg.connect(
            settings.pg_dsn(settings.pg_analytics_db), row_factory=dict_row, connect_timeout=10
        )
    except psycopg.Error as exc:
        raise HTTPException(503, f"Base analytics indisponible : {exc}") from exc
    with conn:
        yield conn


def rows(conn: psycopg.Connection, query: str, params: Any = None) -> list[dict[str, Any]]:
    """Requête tolérante à l'absence d'une table Gold pas encore exportée."""
    try:
        return conn.execute(query, params).fetchall()
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        conn.rollback()
        return []


def _token(request: Request) -> str | None:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header[7:]
    return request.query_params.get("token")  # EventSource ne permet pas d'en-tête


def current_user(request: Request, conn: psycopg.Connection = Depends(db)) -> User:
    """Utilisateur du jeton (401 si absent, invalide ou compte désactivé)."""
    token = _token(request)
    claims = decode_token(token) if token else None
    if not claims:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Authentification requise")
    row = conn.execute(
        "SELECT username, role, full_name, account_id, active FROM users WHERE username = %s",
        (claims["sub"],),
    ).fetchone()
    if not row or not row["active"]:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Compte inconnu ou désactivé")
    return User(row["username"], row["role"], row["full_name"], row["account_id"])


def require(*roles: str) -> Callable[..., User]:
    """Dépendance : l'utilisateur doit avoir l'un des rôles indiqués (403 sinon)."""

    def check(user: User = Depends(current_user)) -> User:
        if user.role not in roles:
            raise HTTPException(status.HTTP_403_FORBIDDEN, "Droits insuffisants")
        return user

    return check


STAFF = require("admin", "analyst")
ADMIN = require("admin")
CLIENT = require("client")


def audit(
    conn: psycopg.Connection,
    user: User | None,
    action: str,
    target: str | None = None,
    details: dict[str, Any] | None = None,
    request: Request | None = None,
) -> None:
    """Trace une action sensible (connexion, décision, paramétrage, gestion des comptes)."""
    conn.execute(
        """INSERT INTO audit_log (username, role, action, target, details, ip)
           VALUES (%s, %s, %s, %s, %s::jsonb, %s)""",
        (
            user.username if user else None,
            user.role if user else None,
            action,
            target,
            json.dumps(details or {}, default=str),
            request.client.host if request and request.client else None,
        ),
    )
