"""Notifications push (Web Push, RFC 8030 + VAPID RFC 8292) vers le téléphone ou l'ordinateur.

Le navigateur s'abonne auprès de son service push (Google FCM, Mozilla, Apple…) avec la clé
publique VAPID du serveur, puis transmet l'abonnement (point de terminaison + clés de
chiffrement) à l'API (table `push_subscriptions`, un par appareil). Le message est chiffré de
bout en bout (aes128gcm) : le service push ne voit pas son contenu.

- Clé privée : `VAPID_PRIVATE_KEY` (32 octets en base64url) ; la clé publique en est dérivée.
  Générer une clé : `python -m fraudguard.api.services.push`.
- `VAPID_SUBJECT` : contact de l'exploitant (`mailto:` ou URL), exigé par les services push.
- Sans clé configurée, le push est désactivé : les notifications restent visibles dans
  l'application (cloche).
- L'envoi se fait dans un thread séparé pour ne pas bloquer le scoring temps réel ; les
  abonnements expirés (404/410) sont supprimés.
- HTTPS vers le service push avec le magasin de certificats du système (`truststore`) : un
  antivirus ou un proxy qui inspecte le HTTPS (certificat d'entreprise) ne bloque pas l'envoi.
- Contenu minimal (titre + phrase : type d'opération et montant, jamais d'identifiant de compte) :
  il peut s'afficher sur l'écran verrouillé.
"""

from __future__ import annotations

import base64
import ipaddress
import json
import logging
import os
import ssl
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlparse

import psycopg
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from requests.adapters import HTTPAdapter

from fraudguard.common.config import get_settings

logger = logging.getLogger(__name__)

_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="webpush")
PUSH_TTL_S = 24 * 3600


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def generate_vapid_key() -> str:
    """Nouvelle clé privée VAPID (P-256, 32 octets bruts en base64url)."""
    key = ec.generate_private_key(ec.SECP256R1())
    return _b64url(key.private_numbers().private_value.to_bytes(32, "big"))


def private_key() -> str | None:
    """Clé privée VAPID configurée (None : push désactivé)."""
    return os.getenv("VAPID_PRIVATE_KEY") or None


def public_key(private: str | None = None) -> str | None:
    """Clé publique (point non compressé de 65 octets, base64url) attendue par le navigateur."""
    private = private or private_key()
    if not private:
        return None
    raw = base64.urlsafe_b64decode(private + "=" * (-len(private) % 4))
    key = ec.derive_private_key(int.from_bytes(raw, "big"), ec.SECP256R1())
    return _b64url(
        key.public_key().public_bytes(
            serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
        )
    )


def valid_endpoint(endpoint: str) -> bool:
    """Point de terminaison acceptable : HTTPS vers un nom d'hôte public.

    Le serveur enverra des requêtes à cette URL : on refuse adresses IP, localhost et noms
    internes pour qu'un abonnement ne puisse pas viser le réseau interne (SSRF).
    """
    try:
        url = urlparse(endpoint)
    except ValueError:
        return False
    host = (url.hostname or "").lower()
    if url.scheme != "https" or not host or "." not in host or host.endswith(".localhost"):
        return False
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return not host.endswith((".local", ".internal"))
    return False  # adresse IP littérale


def subscribe(conn: psycopg.Connection, username: str, sub: dict[str, Any]) -> None:
    """Enregistre (ou réattribue) l'abonnement d'un appareil."""
    conn.execute(
        """INSERT INTO push_subscriptions (endpoint, username, p256dh, auth)
           VALUES (%s, %s, %s, %s)
           ON CONFLICT (endpoint) DO UPDATE
           SET username = EXCLUDED.username, p256dh = EXCLUDED.p256dh, auth = EXCLUDED.auth,
               created_at = now()""",
        (sub["endpoint"], username, sub["keys"]["p256dh"], sub["keys"]["auth"]),
    )


def unsubscribe(conn: psycopg.Connection, username: str, endpoint: str) -> None:
    """Supprime l'abonnement d'un appareil."""
    conn.execute(
        "DELETE FROM push_subscriptions WHERE endpoint = %s AND username = %s",
        (endpoint, username),
    )


def send(
    conn: psycopg.Connection,
    username: str,
    title: str,
    body: str,
    url: str = "/app/notifications",
    tag: str | None = None,
) -> int:
    """Programme l'envoi d'une notification à tous les appareils de l'utilisateur.

    Renvoie le nombre d'appareils visés (0 si le push est désactivé).
    """
    key = private_key()
    if not key:
        return 0
    subs = conn.execute(
        "SELECT endpoint, p256dh, auth FROM push_subscriptions WHERE username = %s",
        (username,),
    ).fetchall()
    if not subs:
        return 0
    payload = json.dumps({"title": title, "body": body, "url": url, "tag": tag})
    targets = [
        {"endpoint": s[0], "keys": {"p256dh": s[1], "auth": s[2]}}
        if not isinstance(s, dict)
        else {"endpoint": s["endpoint"], "keys": {"p256dh": s["p256dh"], "auth": s["auth"]}}
        for s in subs
    ]
    _EXECUTOR.submit(_deliver, targets, payload, key)
    return len(targets)


class _SystemTrustAdapter(HTTPAdapter):
    """Adaptateur HTTPS qui vérifie les certificats avec le magasin du système."""

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:  # noqa: D102
        import truststore

        kwargs["ssl_context"] = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        super().init_poolmanager(*args, **kwargs)


def system_trust_session() -> requests.Session:
    """Session HTTPS faisant confiance aux certificats du système (Windows, macOS, Linux)."""
    session = requests.Session()
    session.mount("https://", _SystemTrustAdapter())
    return session


def _deliver(targets: list[dict[str, Any]], payload: str, key: str) -> None:
    """Envoi effectif (thread de fond) ; purge des abonnements expirés."""
    from pywebpush import WebPushException, webpush  # import tardif : dépendance du push

    claims = {"sub": os.getenv("VAPID_SUBJECT", "mailto:securite@fraudguard.invalid")}
    session = system_trust_session()
    gone: list[str] = []
    for target in targets:
        try:
            webpush(
                target,
                payload,
                vapid_private_key=key,
                vapid_claims=dict(claims),
                ttl=PUSH_TTL_S,
                timeout=10,
                requests_session=session,
            )
        except WebPushException as exc:
            status = getattr(exc.response, "status_code", None)
            if status in (404, 410):
                gone.append(target["endpoint"])
            else:
                logger.warning("Push refusé (%s) : %s", status, exc)
        except Exception as exc:  # noqa: BLE001 - réseau : ne jamais interrompre le thread
            logger.warning("Push impossible : %s", exc)
    if gone:
        try:
            settings = get_settings()
            dsn = settings.pg_dsn(settings.pg_analytics_db)
            with psycopg.connect(dsn, connect_timeout=3) as conn:
                conn.execute("DELETE FROM push_subscriptions WHERE endpoint = ANY(%s)", (gone,))
        except (psycopg.Error, RuntimeError) as exc:
            logger.warning("Purge des abonnements push impossible : %s", exc)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    new_key = generate_vapid_key()
    logger.info("Ajoutez dans .env :\nVAPID_PRIVATE_KEY=%s", new_key)
    logger.info("(clé publique dérivée : %s)", public_key(new_key))
