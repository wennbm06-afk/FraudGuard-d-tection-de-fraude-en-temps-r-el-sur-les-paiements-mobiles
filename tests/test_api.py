"""API : sécurité (mots de passe, jetons), contrôle d'accès, application PWA."""

from __future__ import annotations

import time

from fastapi.testclient import TestClient

from fraudguard.api.app import app
from fraudguard.api.core.security import create_token, decode_token, hash_password, verify_password
from fraudguard.common.config import get_settings

client = TestClient(app)  # sans `with` : le lifespan (Kafka, PostgreSQL) n'est pas démarré
app.state.settings = get_settings()


def test_password_hashing():
    stored = hash_password("S3cret!pass")
    assert stored.startswith("pbkdf2_sha256$") and "S3cret" not in stored
    assert verify_password("S3cret!pass", stored)
    assert not verify_password("mauvais", stored)
    assert hash_password("S3cret!pass") != stored  # sel aléatoire


def test_token_roundtrip_and_tampering():
    token = create_token("alice", "analyst")
    assert decode_token(token)["sub"] == "alice"
    payload, signature = token.split(".")
    forged = create_token("alice", "admin").split(".")[0] + "." + signature
    assert decode_token(forged) is None  # rôle modifié : signature invalide
    assert decode_token(create_token("bob", "admin", ttl_s=-1)) is None  # expiré
    assert decode_token("n'importe.quoi") is None
    assert time.time() < decode_token(token)["exp"]


def test_reference_is_public():
    body = client.get("/api/reference").json()
    assert "TRANSFER" in body["types"] and "app" in body["channels"] and len(body["regions"]) == 12


def test_protected_routes_require_token():
    for path in (
        "/api/kpi",
        "/api/transactions",
        "/api/cases",
        "/api/admin/rules",
        "/api/me/account",
    ):
        assert client.get(path).status_code in (401, 503), path
    assert client.post("/api/auth/logout").status_code in (401, 503)


def test_pwa_assets_served():
    home = client.get("/").text
    assert "FraudGuard" in home and 'id="top-logout"' in home  # déconnexion toujours visible
    assert client.get("/app/history").status_code == 200
    assert client.get("/manifest.webmanifest").json()["display"] == "standalone"
    assert client.get("/sw.js").headers["content-type"].startswith("application/javascript")
    for asset in (
        "/static/js/main.js",
        "/static/js/pages/staff/transaction.js",
        "/static/css/base.css",
        "/static/assets/icon-512.png",
        "/static/assets/icon-maskable-512.png",
        "/static/assets/apple-touch-icon.png",
        "/static/assets/badge-96.png",
    ):
        assert client.get(asset).status_code == 200, asset


def test_totp_rfc6238_vector():
    from fraudguard.api.core.security import totp, verify_totp

    # Vecteur officiel RFC 6238 (SHA-1, secret ASCII "12345678901234567890", t = 59 s) : 94287082
    secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
    assert totp(secret, at=59).endswith("287082")
    assert verify_totp(secret, totp(secret, at=1_000_000), at=1_000_010)
    assert not verify_totp(secret, "000000", at=1_000_000) or totp(secret, at=1_000_000) == "000000"
