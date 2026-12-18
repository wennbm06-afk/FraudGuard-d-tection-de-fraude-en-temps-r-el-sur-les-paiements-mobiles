"""Authentification : connexion (verrouillage après échecs, double authentification TOTP),
profil courant, changement de mot de passe, activation de la 2FA."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import User, audit, current_user, db
from fraudguard.api.core.security import (
    LOCK_MINUTES,
    MAX_FAILED_LOGINS,
    create_token,
    hash_password,
    new_totp_secret,
    otpauth_uri,
    verify_password,
    verify_totp,
)

router = APIRouter(prefix="/api/auth", tags=["authentification"])


class LoginIn(BaseModel):
    """Identifiants (+ code TOTP si la double authentification est activée)."""

    username: str = Field(min_length=1, max_length=60)
    password: str = Field(min_length=1, max_length=200)
    otp: str | None = Field(default=None, max_length=10)


class PasswordIn(BaseModel):
    """Changement de mot de passe."""

    current_password: str
    new_password: str = Field(min_length=8, max_length=200)


class CodeIn(BaseModel):
    """Code TOTP à 6 chiffres."""

    code: str = Field(min_length=6, max_length=10)


def _public(user: dict[str, Any]) -> dict[str, Any]:
    return {k: user.get(k) for k in ("username", "full_name", "role", "account_id", "totp_enabled")}


@router.post("/login")
def login(body: LoginIn, request: Request, conn: psycopg.Connection = Depends(db)) -> dict:
    """Jeton signé (12 h). 5 échecs consécutifs verrouillent le compte 15 min ; tout est audité."""
    user = conn.execute(
        "SELECT *, locked_until > now() AS locked FROM users WHERE username = %s",
        (body.username.strip(),),
    ).fetchone()
    if user and user["locked"]:
        audit(conn, None, "LOGIN_LOCKED", body.username, request=request)
        conn.commit()
        raise HTTPException(
            423, f"Compte verrouillé après {MAX_FAILED_LOGINS} échecs : réessayez plus tard"
        )
    if not user or not user["active"] or not verify_password(body.password, user["password_hash"]):
        if user:
            conn.execute(
                """UPDATE users SET failed_attempts = failed_attempts + 1,
                       locked_until = CASE WHEN failed_attempts + 1 >= %s
                                           THEN now() + make_interval(mins => %s) END
                   WHERE id = %s""",
                (MAX_FAILED_LOGINS, LOCK_MINUTES, user["id"]),
            )
        audit(conn, None, "LOGIN_FAILED", body.username, request=request)
        conn.commit()
        raise HTTPException(401, "Identifiant ou mot de passe incorrect")
    if user["totp_enabled"]:
        if not body.otp:
            raise HTTPException(401, "OTP_REQUIRED")
        if not verify_totp(user["totp_secret"], body.otp):
            audit(conn, None, "LOGIN_OTP_FAILED", body.username, request=request)
            conn.commit()
            raise HTTPException(401, "Code de vérification incorrect")
    conn.execute(
        """UPDATE users SET last_login = now(), failed_attempts = 0, locked_until = NULL
           WHERE id = %s""",
        (user["id"],),
    )
    me = User(user["username"], user["role"], user["full_name"], user["account_id"])
    audit(conn, me, "LOGIN", details={"2fa": bool(user["totp_enabled"])}, request=request)
    conn.commit()
    return {"token": create_token(user["username"], user["role"]), "user": _public(user)}


@router.get("/me")
def me(user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)) -> dict:
    """Profil de l'utilisateur connecté."""
    row = conn.execute("SELECT * FROM users WHERE username = %s", (user.username,)).fetchone()
    return _public(row)


@router.post("/password")
def change_password(
    body: PasswordIn,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict:
    """Change le mot de passe de l'utilisateur connecté."""
    stored = conn.execute(
        "SELECT password_hash FROM users WHERE username = %s", (user.username,)
    ).fetchone()
    if not verify_password(body.current_password, stored["password_hash"]):
        raise HTTPException(400, "Mot de passe actuel incorrect")
    conn.execute(
        "UPDATE users SET password_hash = %s WHERE username = %s",
        (hash_password(body.new_password), user.username),
    )
    audit(conn, user, "PASSWORD_CHANGED", user.username, request=request)
    conn.commit()
    return {"ok": True}


@router.post("/2fa/setup")
def setup_2fa(user: User = Depends(current_user), conn: psycopg.Connection = Depends(db)) -> dict:
    """Génère un secret TOTP (non actif tant qu'un code valide n'a pas été saisi)."""
    secret = new_totp_secret()
    conn.execute(
        "UPDATE users SET totp_secret = %s, totp_enabled = FALSE WHERE username = %s",
        (secret, user.username),
    )
    conn.commit()
    return {"secret": secret, "uri": otpauth_uri(secret, user.username)}


@router.post("/2fa/enable")
def enable_2fa(
    body: CodeIn,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict:
    """Active la 2FA après vérification d'un premier code."""
    row = conn.execute(
        "SELECT totp_secret FROM users WHERE username = %s", (user.username,)
    ).fetchone()
    if not row["totp_secret"] or not verify_totp(row["totp_secret"], body.code):
        raise HTTPException(400, "Code incorrect : vérifiez l'heure du téléphone")
    conn.execute("UPDATE users SET totp_enabled = TRUE WHERE username = %s", (user.username,))
    audit(conn, user, "2FA_ENABLED", user.username, request=request)
    conn.commit()
    return {"ok": True}


@router.post("/2fa/disable")
def disable_2fa(
    body: CodeIn,
    request: Request,
    user: User = Depends(current_user),
    conn: psycopg.Connection = Depends(db),
) -> dict:
    """Désactive la 2FA (un code valide est exigé)."""
    row = conn.execute(
        "SELECT totp_secret FROM users WHERE username = %s", (user.username,)
    ).fetchone()
    if not row["totp_secret"] or not verify_totp(row["totp_secret"], body.code):
        raise HTTPException(400, "Code incorrect")
    conn.execute(
        "UPDATE users SET totp_enabled = FALSE, totp_secret = NULL WHERE username = %s",
        (user.username,),
    )
    audit(conn, user, "2FA_DISABLED", user.username, request=request)
    conn.commit()
    return {"ok": True}
