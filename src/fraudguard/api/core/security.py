"""Sécurité de l'API : hachage des mots de passe (PBKDF2-SHA256) et jetons signés (HMAC-SHA256).

Jeton = base64url(JSON {sub, role, exp}) + "." + base64url(HMAC(clé, payload)). La clé vient de
`API_SECRET_KEY` (jamais dans le code). Bibliothèque standard uniquement.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any

PBKDF2_ITERATIONS = 240_000
TOKEN_TTL_S = 12 * 3600
ROLES = ("admin", "analyst", "client")


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def hash_password(password: str, salt: bytes | None = None) -> str:
    """Empreinte `pbkdf2_sha256$itérations$sel$hash`."""
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${_b64(salt)}${_b64(digest)}"


def verify_password(password: str, stored: str) -> bool:
    """Vérification à temps constant."""
    try:
        algo, iterations, salt, digest = stored.split("$")
    except ValueError:
        return False
    if algo != "pbkdf2_sha256":
        return False
    candidate = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), _unb64(salt), int(iterations)
    )
    return hmac.compare_digest(candidate, _unb64(digest))


def secret_key() -> bytes:
    """Clé de signature (API_SECRET_KEY ; sinon éphémère : sessions perdues au redémarrage)."""
    key = os.getenv("API_SECRET_KEY")
    if not key:
        key = _EPHEMERAL
    return key.encode("utf-8")


_EPHEMERAL = secrets.token_hex(32)


def create_token(username: str, role: str, ttl_s: int = TOKEN_TTL_S) -> str:
    """Jeton signé portant l'identité et le rôle."""
    payload = _b64(
        json.dumps({"sub": username, "role": role, "exp": int(time.time()) + ttl_s}).encode()
    )
    signature = _b64(hmac.new(secret_key(), payload.encode(), hashlib.sha256).digest())
    return f"{payload}.{signature}"


def decode_token(token: str) -> dict[str, Any] | None:
    """Charge utile si la signature est valide et le jeton non expiré, sinon None."""
    try:
        payload, signature = token.split(".")
    except ValueError:
        return None
    expected = _b64(hmac.new(secret_key(), payload.encode(), hashlib.sha256).digest())
    if not hmac.compare_digest(expected, signature):
        return None
    try:
        data = json.loads(_unb64(payload))
    except ValueError:
        return None
    if data.get("exp", 0) < time.time() or data.get("role") not in ROLES:
        return None
    return data


# --- double authentification (TOTP) ---------------------------------------------------
TOTP_STEP_S = 30
TOTP_DIGITS = 6
MAX_FAILED_LOGINS = 5
LOCK_MINUTES = 15


def new_totp_secret() -> str:
    """Secret TOTP aléatoire (160 bits, base32, compatible Google/Microsoft Authenticator)."""
    return base64.b32encode(secrets.token_bytes(20)).decode("ascii").rstrip("=")


def totp(secret: str, at: float | None = None, step_offset: int = 0) -> str:
    """Code TOTP (RFC 6238 : HMAC-SHA1, pas de 30 s, 6 chiffres)."""
    key = base64.b32decode(secret + "=" * (-len(secret) % 8), casefold=True)
    counter = int((at if at is not None else time.time()) // TOTP_STEP_S) + step_offset
    digest = hmac.new(key, counter.to_bytes(8, "big"), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code = int.from_bytes(digest[offset : offset + 4], "big") & 0x7FFFFFFF
    return str(code % 10**TOTP_DIGITS).zfill(TOTP_DIGITS)


def verify_totp(secret: str, code: str, at: float | None = None) -> bool:
    """Code valide sur la fenêtre courante ± 1 pas (tolérance de dérive d'horloge)."""
    code = (code or "").strip().replace(" ", "")
    return any(hmac.compare_digest(totp(secret, at, d), code) for d in (-1, 0, 1))


def otpauth_uri(secret: str, username: str, issuer: str = "FraudGuard") -> str:
    """URI à saisir (ou scanner) dans l'application d'authentification."""
    return f"otpauth://totp/{issuer}:{username}?secret={secret}&issuer={issuer}&digits=6&period=30"
