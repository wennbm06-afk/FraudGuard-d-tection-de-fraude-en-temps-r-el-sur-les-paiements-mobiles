"""Administration : règles métier, comptes utilisateurs, journal d'audit."""

from __future__ import annotations

import json
from typing import Any, Literal

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from fraudguard.api.core.deps import ADMIN, User, audit, db, rows
from fraudguard.api.core.security import hash_password
from fraudguard.common.business_rules import DEFAULT_RULES

router = APIRouter(prefix="/api/admin", tags=["administration"])

DEFAULT_PARAMS = {r.code: r.params for r in DEFAULT_RULES}


class RuleUpdate(BaseModel):
    """Paramétrage d'une règle (prise en compte par la couche speed sous 60 s)."""

    enabled: bool | None = None
    action: Literal["REVIEW", "BLOCK"] | None = None
    params: dict[str, Any] | None = None
    severity: int | None = Field(default=None, ge=1, le=3)


class UserIn(BaseModel):
    """Création d'un compte."""

    username: str = Field(min_length=3, max_length=60, pattern=r"^[a-zA-Z0-9._-]+$")
    full_name: str = Field(min_length=2, max_length=120)
    password: str = Field(min_length=8, max_length=200)
    role: Literal["admin", "analyst", "client"]
    account_id: str | None = Field(default=None, pattern=r"^ACC-\d{7}$")


class UserUpdate(BaseModel):
    """Modification d'un compte."""

    full_name: str | None = Field(default=None, min_length=2, max_length=120)
    role: Literal["admin", "analyst", "client"] | None = None
    active: bool | None = None
    password: str | None = Field(default=None, min_length=8, max_length=200)
    account_id: str | None = Field(default=None, pattern=r"^ACC-\d{7}$")


# --------------------------------------------------------------------------- règles métier
@router.get("/rules")
def list_rules(_: User = Depends(ADMIN), conn: psycopg.Connection = Depends(db)) -> list[dict]:
    """Règles et leur paramétrage courant."""
    return rows(conn, "SELECT * FROM business_rules ORDER BY code")


def _validate_params(code: str, params: dict[str, Any]) -> dict[str, Any]:
    """Seules les clés connues de la règle sont acceptées, avec le type de la valeur par défaut."""
    expected = DEFAULT_PARAMS.get(code)
    if expected is None:
        raise HTTPException(404, "Règle inconnue")
    clean: dict[str, Any] = {}
    for key, default in expected.items():
        value = params.get(key, default)
        try:
            if isinstance(default, list):
                clean[key] = [str(v) for v in value]
            elif isinstance(default, int) and not isinstance(default, bool):
                clean[key] = int(value)
            else:
                clean[key] = float(value)
        except (TypeError, ValueError) as exc:
            raise HTTPException(422, f"Paramètre {key} invalide") from exc
        if not isinstance(default, list) and clean[key] < 0:
            raise HTTPException(422, f"Paramètre {key} négatif")
    unknown = set(params) - set(expected)
    if unknown:
        raise HTTPException(422, f"Paramètres inconnus : {sorted(unknown)}")
    return clean


@router.put("/rules/{code}")
def update_rule(
    code: str,
    body: RuleUpdate,
    request: Request,
    user: User = Depends(ADMIN),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Active/désactive une règle, change son action, sa sévérité ou ses seuils (audité)."""
    before = conn.execute("SELECT * FROM business_rules WHERE code = %s", (code,)).fetchone()
    if not before:
        raise HTTPException(404, "Règle inconnue")
    params = _validate_params(code, body.params) if body.params is not None else before["params"]
    after = conn.execute(
        """UPDATE business_rules
           SET enabled = coalesce(%s, enabled), action = coalesce(%s, action),
               severity = coalesce(%s, severity), params = %s::jsonb,
               updated_by = %s, updated_at = now()
           WHERE code = %s RETURNING *""",
        (body.enabled, body.action, body.severity, json.dumps(params), user.username, code),
    ).fetchone()
    changes = {
        k: {"avant": before[k], "après": after[k]}
        for k in ("enabled", "action", "severity", "params")
        if before[k] != after[k]
    }
    audit(conn, user, "RULE_UPDATED", code, changes, request)
    conn.commit()
    return after


@router.post("/rules/{code}/reset")
def reset_rule(
    code: str, request: Request, user: User = Depends(ADMIN), conn: psycopg.Connection = Depends(db)
) -> dict[str, Any]:
    """Rétablit les valeurs par défaut d'une règle."""
    default = next((r for r in DEFAULT_RULES if r.code == code), None)
    if default is None:
        raise HTTPException(404, "Règle inconnue")
    row = conn.execute(
        """UPDATE business_rules SET enabled = %s, action = %s, severity = %s, params = %s::jsonb,
                  updated_by = %s, updated_at = now() WHERE code = %s RETURNING *""",
        (
            default.enabled,
            default.action,
            default.severity,
            json.dumps(default.params),
            user.username,
            code,
        ),
    ).fetchone()
    audit(conn, user, "RULE_RESET", code, request=request)
    conn.commit()
    return row


# --------------------------------------------------------------------------- utilisateurs
USER_COLUMNS = (
    "id, username, full_name, role, account_id, active, created_at, last_login, "
    "failed_attempts, locked_until > now() AS locked, totp_enabled"
)


@router.get("/users")
def list_users(_: User = Depends(ADMIN), conn: psycopg.Connection = Depends(db)) -> list[dict]:
    """Comptes (sans empreinte de mot de passe)."""
    return rows(conn, f"SELECT {USER_COLUMNS} FROM users ORDER BY role, username")  # noqa: S608


@router.post("/users", status_code=201)
def create_user(
    body: UserIn,
    request: Request,
    user: User = Depends(ADMIN),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Crée un compte (un client doit être rattaché à un compte bancaire ACC-xxxxxxx)."""
    if body.role == "client" and not body.account_id:
        raise HTTPException(422, "Un client doit être rattaché à un compte (account_id)")
    try:
        row = conn.execute(
            f"""INSERT INTO users (username, full_name, password_hash, role, account_id)
                VALUES (%s, %s, %s, %s, %s) RETURNING {USER_COLUMNS}""",  # noqa: S608
            (
                body.username,
                body.full_name,
                hash_password(body.password),
                body.role,
                body.account_id if body.role == "client" else None,
            ),
        ).fetchone()
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(409, "Identifiant déjà utilisé") from exc
    audit(conn, user, "USER_CREATED", body.username, {"role": body.role}, request)
    conn.commit()
    return row


@router.patch("/users/{username}")
def update_user(
    username: str,
    body: UserUpdate,
    request: Request,
    user: User = Depends(ADMIN),
    conn: psycopg.Connection = Depends(db),
) -> dict[str, Any]:
    """Modifie, désactive ou réinitialise le mot de passe d'un compte."""
    if username == user.username and (body.active is False or (body.role and body.role != "admin")):
        raise HTTPException(400, "Un administrateur ne peut pas se désactiver ni se rétrograder")
    sets, params = [], []
    for col in ("full_name", "role", "active", "account_id"):
        value = getattr(body, col)
        if value is not None:
            sets.append(f"{col} = %s")
            params.append(value)
    if body.password:
        sets.append("password_hash = %s")
        params.append(hash_password(body.password))
    if body.password or body.active:
        # Réinitialisation du mot de passe ou réactivation : déverrouillage du compte.
        sets.append("failed_attempts = 0, locked_until = NULL")
    if not sets:
        raise HTTPException(422, "Aucune modification")
    try:
        row = conn.execute(
            f"UPDATE users SET {', '.join(sets)} WHERE username = %s RETURNING {USER_COLUMNS}",  # noqa: S608
            [*params, username],
        ).fetchone()
    except psycopg.errors.CheckViolation as exc:
        raise HTTPException(422, "Un client doit être rattaché à un compte") from exc
    if not row:
        raise HTTPException(404, "Utilisateur inconnu")
    details = body.model_dump(exclude_none=True, exclude={"password"})
    if body.password:
        details["password"] = "réinitialisé"
    audit(conn, user, "USER_UPDATED", username, details, request)
    conn.commit()
    return row


# --------------------------------------------------------------------------- audit
@router.get("/audit")
def audit_log(
    _: User = Depends(ADMIN),
    conn: psycopg.Connection = Depends(db),
    username: str | None = None,
    action: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
) -> dict[str, Any]:
    """Journal d'audit (qui a fait quoi, quand, depuis où)."""
    where, params = [], []
    if username:
        where.append("username = %s")
        params.append(username)
    if action:
        where.append("action = %s")
        params.append(action)
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    total = rows(conn, f"SELECT count(*) AS n FROM audit_log {clause}", params)  # noqa: S608
    items = rows(
        conn,
        f"SELECT * FROM audit_log {clause} ORDER BY ts DESC LIMIT %s OFFSET %s",  # noqa: S608
        [*params, page_size, (page - 1) * page_size],
    )
    actions = [r["action"] for r in rows(conn, "SELECT DISTINCT action FROM audit_log ORDER BY 1")]
    return {"total": total[0]["n"] if total else 0, "items": items, "actions": actions}
