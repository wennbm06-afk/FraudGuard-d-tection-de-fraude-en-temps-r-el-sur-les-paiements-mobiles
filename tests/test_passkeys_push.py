"""Passkeys (WebAuthn) et notifications push : vérifications sans navigateur ni PostgreSQL.

Un authentificateur logiciel (clé P-256, attestation « none ») produit de vraies signatures
WebAuthn ; une base en mémoire remplace les tables `passkeys` et `webauthn_challenges`.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from types import SimpleNamespace

import cbor2
import pytest
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import HTTPException
from fastapi.testclient import TestClient

from fraudguard.api.app import app
from fraudguard.api.services import passkeys, push

ORIGIN = "http://localhost:8070"
REQUEST = SimpleNamespace(
    url=SimpleNamespace(hostname="localhost", scheme="http", netloc="localhost:8070")
)


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


# --------------------------------------------------------------------------- base en mémoire
class FakeConn:
    """Juste ce qu'il faut de SQL pour services/passkeys.py."""

    def __init__(self) -> None:
        self.challenges: dict[str, dict] = {}
        self.passkeys: list[dict] = []

    def execute(self, sql: str, params: tuple = ()) -> SimpleNamespace:
        q = " ".join(sql.split())
        result: list = []
        if q.startswith("DELETE FROM webauthn_challenges WHERE expires_at"):
            pass
        elif q.startswith("INSERT INTO webauthn_challenges"):
            cid, user, purpose, challenge, _ = params
            self.challenges[cid] = {"username": user, "purpose": purpose, "challenge": challenge}
        elif q.startswith("DELETE FROM webauthn_challenges WHERE id"):
            row = self.challenges.get(params[0])
            if row and row["purpose"] == params[1]:
                del self.challenges[params[0]]
                result = [row]
        elif q.startswith("SELECT credential_id FROM passkeys"):
            result = [p for p in self.passkeys if p["username"] == params[0]]
        elif q.startswith("INSERT INTO passkeys"):
            if any(p["credential_id"] == params[1] for p in self.passkeys):
                raise HTTPException(409)
            cols = ("username", "credential_id", "public_key", "sign_count", "device")
            row = dict(zip(cols, params, strict=True))
            row.update(id=len(self.passkeys) + 1, created_at="now")
            self.passkeys.append(row)
            result = [row]
        elif q.startswith("SELECT id, username, public_key, sign_count FROM passkeys"):
            result = [p for p in self.passkeys if p["credential_id"] == params[0]]
        elif q.startswith("UPDATE passkeys SET sign_count"):
            next(p for p in self.passkeys if p["id"] == params[1])["sign_count"] = params[0]
        elif q.startswith("SELECT 1 FROM passkeys"):
            result = [p for p in self.passkeys if p["username"] == params[0]][:1]
        else:  # pragma: no cover
            raise AssertionError(f"SQL inattendu : {q}")
        return SimpleNamespace(
            fetchone=lambda: result[0] if result else None, fetchall=lambda: result
        )


# --------------------------------------------------------------------------- authentificateur
class SoftAuthenticator:
    """Authentificateur de plateforme simulé (empreinte « réussie » : drapeaux UP + UV)."""

    def __init__(self, rp_id: str = "localhost") -> None:
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.cred_id = os.urandom(16)
        self.rp_hash = hashlib.sha256(rp_id.encode()).digest()
        self.counter = 0

    def _client_data(self, kind: str, options: dict, origin: str) -> bytes:
        return json.dumps(
            {
                "type": kind,
                "challenge": options["challenge"],
                "origin": origin,
                "crossOrigin": False,
            }
        ).encode()

    def create(self, options: dict, origin: str = ORIGIN) -> dict:
        nums = self.key.public_key().public_numbers()
        cose = cbor2.dumps(
            {1: 2, 3: -7, -1: 1, -2: nums.x.to_bytes(32, "big"), -3: nums.y.to_bytes(32, "big")}
        )
        auth_data = (
            self.rp_hash
            + bytes([0x45])
            + self.counter.to_bytes(4, "big")
            + bytes(16)
            + len(self.cred_id).to_bytes(2, "big")
            + self.cred_id
            + cose
        )
        attestation = cbor2.dumps({"fmt": "none", "attStmt": {}, "authData": auth_data})
        return {
            "id": b64(self.cred_id),
            "rawId": b64(self.cred_id),
            "type": "public-key",
            "response": {
                "clientDataJSON": b64(self._client_data("webauthn.create", options, origin)),
                "attestationObject": b64(attestation),
            },
            "clientExtensionResults": {},
        }

    def get(self, options: dict, origin: str = ORIGIN, flags: int = 0x05) -> dict:
        self.counter += 1
        auth_data = self.rp_hash + bytes([flags]) + self.counter.to_bytes(4, "big")
        client_data = self._client_data("webauthn.get", options, origin)
        signature = self.key.sign(
            auth_data + hashlib.sha256(client_data).digest(), ec.ECDSA(hashes.SHA256())
        )
        return {
            "id": b64(self.cred_id),
            "rawId": b64(self.cred_id),
            "type": "public-key",
            "response": {
                "clientDataJSON": b64(client_data),
                "authenticatorData": b64(auth_data),
                "signature": b64(signature),
            },
            "clientExtensionResults": {},
        }


@pytest.fixture(autouse=True)
def _rp_from_request(monkeypatch):
    monkeypatch.delenv("WEBAUTHN_RP_ID", raising=False)
    monkeypatch.delenv("WEBAUTHN_ORIGINS", raising=False)


def enrolled(conn: FakeConn, username: str = "client") -> SoftAuthenticator:
    device = SoftAuthenticator()
    reg = passkeys.registration_options(conn, REQUEST, username, "Titulaire du compte")
    assert reg["options"]["authenticatorSelection"]["userVerification"] == "required"
    passkeys.register(
        conn, REQUEST, username, reg["challenge_id"], device.create(reg["options"]), "Test"
    )
    return device


# --------------------------------------------------------------------------- passkeys
def test_passkey_register_then_login():
    conn = FakeConn()
    device = enrolled(conn)
    stored = conn.passkeys[0]
    assert stored["credential_id"] == b64(device.cred_id) and stored["device"] == "Test"
    assert b"Client" not in passkeys.user_handle("client")  # identifiant opaque

    auth = passkeys.authentication_options(conn, REQUEST, "login")  # passkey découvrable
    assert (
        passkeys.verify_assertion(
            conn, REQUEST, auth["challenge_id"], "login", device.get(auth["options"])
        )
        == "client"
    )
    assert stored["sign_count"] == 1


def test_challenge_single_use_and_bound_to_purpose():
    conn = FakeConn()
    device = enrolled(conn)
    auth = passkeys.authentication_options(conn, REQUEST, "confirm:TX-1", "client")
    assert auth["options"]["allowCredentials"][0]["id"] == b64(device.cred_id)
    signed = device.get(auth["options"])
    with pytest.raises(HTTPException):  # signature pour TX-1 présentée pour une autre opération
        passkeys.verify_assertion(conn, REQUEST, auth["challenge_id"], "confirm:TX-2", signed)
    assert passkeys.verify_assertion(
        conn, REQUEST, auth["challenge_id"], "confirm:TX-1", signed, "client"
    )
    with pytest.raises(HTTPException) as replay:  # rejeu
        passkeys.verify_assertion(
            conn, REQUEST, auth["challenge_id"], "confirm:TX-1", signed, "client"
        )
    assert replay.value.status_code == 400


@pytest.mark.parametrize(
    ("tamper", "status"),
    [
        ({"origin": "https://hameconnage.example"}, 401),  # site d'hameçonnage
        ({"flags": 0x01}, 401),  # présence sans vérification biométrique (UV absent)
    ],
)
def test_assertion_rejected(tamper, status):
    conn = FakeConn()
    device = enrolled(conn)
    auth = passkeys.authentication_options(conn, REQUEST, "login")
    with pytest.raises(HTTPException) as exc:
        passkeys.verify_assertion(
            conn, REQUEST, auth["challenge_id"], "login", device.get(auth["options"], **tamper)
        )
    assert exc.value.status_code == status


def test_assertion_wrong_user_and_cloned_authenticator():
    conn = FakeConn()
    device = enrolled(conn, "alice")
    auth = passkeys.authentication_options(conn, REQUEST, "confirm:TX-1", "bob")
    with pytest.raises(HTTPException) as other:  # passkey d'alice pour une opération de bob
        passkeys.verify_assertion(
            conn, REQUEST, auth["challenge_id"], "confirm:TX-1", device.get(auth["options"])
        )
    assert other.value.status_code == 403  # confirmation : le client n'est pas déconnecté
    conn.passkeys[0]["sign_count"] = 50  # compteur serveur en avance : clone probable
    auth = passkeys.authentication_options(conn, REQUEST, "login")
    with pytest.raises(HTTPException):
        passkeys.verify_assertion(
            conn, REQUEST, auth["challenge_id"], "login", device.get(auth["options"])
        )


def test_relying_party_configuration(monkeypatch):
    assert passkeys.relying_party(REQUEST) == ("localhost", [ORIGIN])
    monkeypatch.setenv("WEBAUTHN_RP_ID", "fraudguard.example")
    monkeypatch.setenv(
        "WEBAUTHN_ORIGINS", "https://fraudguard.example, https://app.fraudguard.example"
    )
    assert passkeys.relying_party(REQUEST) == (
        "fraudguard.example",
        ["https://fraudguard.example", "https://app.fraudguard.example"],
    )


# --------------------------------------------------------------------------- push
def test_vapid_key_pair():
    from py_vapid import Vapid

    private = push.generate_vapid_key()
    public = unb64(push.public_key(private))
    assert len(public) == 65 and public[0] == 0x04  # point P-256 non compressé
    assert len(unb64(private)) == 32
    assert Vapid.from_string(private).public_key.public_numbers().x == int.from_bytes(
        public[1:33], "big"
    )


@pytest.mark.parametrize(
    ("endpoint", "ok"),
    [
        ("https://fcm.googleapis.com/fcm/send/abc", True),
        ("https://updates.push.services.mozilla.com/wpush/v2/x", True),
        ("https://web.push.apple.com/QF4w", True),
        ("http://fcm.googleapis.com/fcm/send/abc", False),  # pas HTTPS
        ("https://127.0.0.1/x", False),  # adresse IP (SSRF)
        ("https://[::1]/x", False),
        ("https://localhost/x", False),
        ("https://minio/x", False),  # nom interne Docker
        ("https://db.internal/x", False),
        ("file:///etc/passwd", False),
    ],
)
def test_push_endpoint_validation(endpoint, ok):
    assert push.valid_endpoint(endpoint) is ok


def test_push_disabled_without_key(monkeypatch):
    monkeypatch.delenv("VAPID_PRIVATE_KEY", raising=False)
    assert TestClient(app).get("/api/push/key").json() == {"enabled": False, "public_key": None}
    assert push.send(None, "client", "t", "b") == 0  # aucune requête SQL ni envoi
    monkeypatch.setenv("VAPID_PRIVATE_KEY", push.generate_vapid_key())
    body = TestClient(app).get("/api/push/key").json()
    assert body["enabled"] and re.fullmatch(r"[A-Za-z0-9_-]{87}", body["public_key"])


def test_security_routes_protected_and_assets_served():
    client = TestClient(app)
    for method, path in [
        ("get", "/api/auth/passkeys"),
        ("post", "/api/auth/passkeys/register/options"),
        ("post", "/api/push/subscribe"),
        ("post", "/api/me/transactions/TX-1/confirm"),
    ]:
        assert getattr(client, method)(path).status_code in (401, 422, 503), path
    for asset in ("/static/js/security.js", "/static/js/lib/webauthn.js", "/static/js/lib/push.js"):
        assert client.get(asset).status_code == 200, asset
    assert "notificationclick" in client.get("/sw.js").text
