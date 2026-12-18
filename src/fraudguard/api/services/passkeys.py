"""Passkeys (WebAuthn) : connexion sans mot de passe et validation biométrique d'une opération.

L'empreinte digitale, Face ID ou Windows Hello ne quittent jamais l'appareil : le navigateur
signe un défi aléatoire avec une clé privée stockée dans l'authentificateur ; le serveur ne
conserve que la clé publique (table `passkeys`) et vérifie la signature (bibliothèque `webauthn`).

- Chaque défi est à usage unique, lié à un objet (`purpose`) et expire après 2 minutes
  (table `webauthn_challenges`) : une signature ne peut être rejouée ni détournée vers une
  autre opération (le défi de confirmation porte l'identifiant de la transaction).
- La vérification de l'utilisateur (biométrie ou code de l'appareil) est exigée.
- Le compteur de signatures est contrôlé (détection d'un authentificateur cloné).

Partie de confiance : `WEBAUTHN_RP_ID` (nom de domaine, jamais une adresse IP) et
`WEBAUTHN_ORIGINS` (origines autorisées, séparées par des virgules). À défaut, l'hôte de la
requête est utilisé : il faut alors ouvrir l'application sur http://localhost:8070 (WebAuthn
exige HTTPS, sauf sur localhost).
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
from typing import Any

import psycopg
from fastapi import HTTPException, Request
from webauthn import (
    generate_authentication_options,
    generate_registration_options,
    options_to_json,
    verify_authentication_response,
    verify_registration_response,
)
from webauthn.helpers import base64url_to_bytes, bytes_to_base64url
from webauthn.helpers.exceptions import WebAuthnException
from webauthn.helpers.structs import (
    AuthenticatorSelectionCriteria,
    PublicKeyCredentialDescriptor,
    ResidentKeyRequirement,
    UserVerificationRequirement,
)

RP_NAME = "FraudGuard"
CHALLENGE_TTL_S = 120
MAX_PASSKEYS = 10


def relying_party(request: Request) -> tuple[str, list[str]]:
    """Identifiant de la partie de confiance et origines acceptées."""
    rp_id = os.getenv("WEBAUTHN_RP_ID") or request.url.hostname or "localhost"
    origins = [o.strip() for o in os.getenv("WEBAUTHN_ORIGINS", "").split(",") if o.strip()]
    if not origins:
        origins = [f"{request.url.scheme}://{request.url.netloc}"]
    return rp_id, origins


def user_handle(username: str) -> bytes:
    """Identifiant opaque transmis à l'authentificateur (aucune donnée personnelle en clair)."""
    return hashlib.sha256(f"fraudguard:{username}".encode()).digest()[:16]


# --------------------------------------------------------------------------- défis
def new_challenge(
    conn: psycopg.Connection, purpose: str, username: str | None
) -> tuple[str, bytes]:
    """Crée un défi aléatoire (32 octets) ; renvoie son identifiant et sa valeur."""
    challenge_id = secrets.token_urlsafe(18)
    challenge = secrets.token_bytes(32)
    conn.execute("DELETE FROM webauthn_challenges WHERE expires_at < now()")
    conn.execute(
        """INSERT INTO webauthn_challenges (id, username, purpose, challenge, expires_at)
           VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s))""",
        (challenge_id, username, purpose, challenge, CHALLENGE_TTL_S),
    )
    return challenge_id, challenge


def take_challenge(
    conn: psycopg.Connection, challenge_id: str, purpose: str
) -> tuple[str | None, bytes]:
    """Consomme un défi (usage unique) ; 400 s'il est inconnu, expiré ou d'un autre objet."""
    row = conn.execute(
        """DELETE FROM webauthn_challenges
           WHERE id = %s AND purpose = %s AND expires_at > now()
           RETURNING username, challenge""",
        (challenge_id, purpose),
    ).fetchone()
    if not row:
        raise HTTPException(400, "Demande expirée : recommencez la vérification")
    return _get(row, "username", 0), bytes(_get(row, "challenge", 1))


def _get(row: Any, key: str, index: int) -> Any:
    return row[key] if isinstance(row, dict) else row[index]


def _options(opts: Any) -> dict[str, Any]:
    return json.loads(options_to_json(opts))


# --------------------------------------------------------------------------- enregistrement
def registration_options(
    conn: psycopg.Connection, request: Request, username: str, display_name: str
) -> dict[str, Any]:
    """Options de création d'une passkey (les passkeys existantes sont exclues)."""
    existing = [
        _get(r, "credential_id", 0)
        for r in conn.execute(
            "SELECT credential_id FROM passkeys WHERE username = %s", (username,)
        ).fetchall()
    ]
    if len(existing) >= MAX_PASSKEYS:
        raise HTTPException(400, f"Nombre maximal de passkeys atteint ({MAX_PASSKEYS})")
    rp_id, _ = relying_party(request)
    challenge_id, challenge = new_challenge(conn, "register", username)
    opts = generate_registration_options(
        rp_id=rp_id,
        rp_name=RP_NAME,
        user_name=username,
        user_id=user_handle(username),
        user_display_name=display_name,
        challenge=challenge,
        authenticator_selection=AuthenticatorSelectionCriteria(
            resident_key=ResidentKeyRequirement.PREFERRED,
            user_verification=UserVerificationRequirement.REQUIRED,
        ),
        exclude_credentials=[
            PublicKeyCredentialDescriptor(id=base64url_to_bytes(c)) for c in existing
        ],
    )
    return {"challenge_id": challenge_id, "options": _options(opts)}


def register(
    conn: psycopg.Connection,
    request: Request,
    username: str,
    challenge_id: str,
    credential: dict[str, Any],
    device: str | None,
) -> dict[str, Any]:
    """Vérifie l'attestation renvoyée par le navigateur et enregistre la clé publique."""
    owner, challenge = take_challenge(conn, challenge_id, "register")
    if owner != username:
        raise HTTPException(400, "Demande invalide")
    rp_id, origins = relying_party(request)
    try:
        verified = verify_registration_response(
            credential=credential,
            expected_challenge=challenge,
            expected_rp_id=rp_id,
            expected_origin=origins,
            require_user_verification=True,
        )
    except WebAuthnException as exc:
        raise HTTPException(400, f"Passkey refusée : {exc}") from exc
    credential_id = bytes_to_base64url(verified.credential_id)
    try:
        row = conn.execute(
            """INSERT INTO passkeys (username, credential_id, public_key, sign_count, device)
               VALUES (%s, %s, %s, %s, %s) RETURNING id, device, created_at""",
            (
                username,
                credential_id,
                verified.credential_public_key,
                verified.sign_count,
                (device or "Appareil").strip()[:60],
            ),
        ).fetchone()
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(409, "Cette passkey est déjà enregistrée") from exc
    return {
        "id": _get(row, "id", 0),
        "device": _get(row, "device", 1),
        "created_at": _get(row, "created_at", 2),
    }


# --------------------------------------------------------------------------- vérification
def authentication_options(
    conn: psycopg.Connection, request: Request, purpose: str, username: str | None = None
) -> dict[str, Any]:
    """Options de signature. Avec `username` : limitées à ses passkeys ; sinon passkey
    découvrable (le navigateur propose les comptes enregistrés sur l'appareil)."""
    allowed = []
    if username:
        allowed = [
            PublicKeyCredentialDescriptor(id=base64url_to_bytes(_get(r, "credential_id", 0)))
            for r in conn.execute(
                "SELECT credential_id FROM passkeys WHERE username = %s", (username,)
            ).fetchall()
        ]
    rp_id, _ = relying_party(request)
    challenge_id, challenge = new_challenge(conn, purpose, username)
    opts = generate_authentication_options(
        rp_id=rp_id,
        challenge=challenge,
        allow_credentials=allowed,
        user_verification=UserVerificationRequirement.REQUIRED,
    )
    return {"challenge_id": challenge_id, "options": _options(opts)}


def verify_assertion(
    conn: psycopg.Connection,
    request: Request,
    challenge_id: str,
    purpose: str,
    credential: dict[str, Any],
    username: str | None = None,
) -> str:
    """Vérifie une signature WebAuthn ; renvoie le titulaire de la passkey.

    `username` : utilisateur attendu (confirmation d'une opération par un client connecté).
    Échec : 401 pour une connexion, 403 pour une confirmation (l'utilisateur reste connecté :
    le frontend renvoie à l'écran de connexion sur tout 401).
    """
    denied = 401 if purpose == "login" else 403
    expected_user, challenge = take_challenge(conn, challenge_id, purpose)
    passkey = conn.execute(
        "SELECT id, username, public_key, sign_count FROM passkeys WHERE credential_id = %s",
        (str(credential.get("id") or credential.get("rawId") or ""),),
    ).fetchone()
    if not passkey:
        raise HTTPException(denied, "Passkey inconnue : connectez-vous avec votre mot de passe")
    owner = _get(passkey, "username", 1)
    if (expected_user and owner != expected_user) or (username and owner != username):
        raise HTTPException(denied, "Cette passkey n'appartient pas à ce compte")
    rp_id, origins = relying_party(request)
    try:
        verified = verify_authentication_response(
            credential=credential,
            expected_challenge=challenge,
            expected_rp_id=rp_id,
            expected_origin=origins,
            credential_public_key=bytes(_get(passkey, "public_key", 2)),
            credential_current_sign_count=int(_get(passkey, "sign_count", 3)),
            require_user_verification=True,
        )
    except WebAuthnException as exc:
        raise HTTPException(denied, f"Vérification biométrique refusée : {exc}") from exc
    conn.execute(
        "UPDATE passkeys SET sign_count = %s, last_used = now() WHERE id = %s",
        (verified.new_sign_count, _get(passkey, "id", 0)),
    )
    return owner


def has_passkey(conn: psycopg.Connection, username: str) -> bool:
    """L'utilisateur a-t-il au moins une passkey ?"""
    return (
        conn.execute("SELECT 1 FROM passkeys WHERE username = %s LIMIT 1", (username,)).fetchone()
        is not None
    )
