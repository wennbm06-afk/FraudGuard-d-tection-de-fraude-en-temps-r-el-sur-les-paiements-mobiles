"""Schéma de la base de service `analytics` (tables applicatives) et données initiales.

Les tables Gold (`kpi_daily`, `fraud_cube`, `fraud_scores`) sont remplacées par gold/serving.py ;
les tables ci-dessous appartiennent à l'application et ne sont jamais écrasées.
"""

from __future__ import annotations

import logging
import os

import psycopg

from fraudguard.api.core.security import hash_password
from fraudguard.common.business_rules import WATCHLIST_DDL, seed_rules

logger = logging.getLogger(__name__)

SCORE_COLUMNS_DDL = """
    transaction_id  TEXT PRIMARY KEY,
    account_key     TEXT,
    dest_key        TEXT,
    event_ts        TIMESTAMPTZ,
    type            TEXT,
    amount          DOUBLE PRECISION,
    channel         TEXT,
    location        TEXT,
    score           DOUBLE PRECISION,
    prediction      INTEGER,
    decision        TEXT,
    decision_reason TEXT,
    rule_hits       TEXT,
    top_factors     TEXT,
    model_version   TEXT,
    scored_ts       TIMESTAMPTZ,
    received_at     TIMESTAMPTZ DEFAULT now()
"""

APP_DDL = f"""
CREATE TABLE IF NOT EXISTS live_scores ({SCORE_COLUMNS_DDL});
CREATE TABLE IF NOT EXISTS alerts ({SCORE_COLUMNS_DDL});

CREATE TABLE IF NOT EXISTS users (
    id            SERIAL PRIMARY KEY,
    username      TEXT UNIQUE NOT NULL,
    full_name     TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL CHECK (role IN ('admin', 'analyst', 'client')),
    account_id    TEXT,
    active        BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login    TIMESTAMPTZ,
    CHECK (role <> 'client' OR account_id IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS cases (
    transaction_id TEXT PRIMARY KEY,
    status   TEXT NOT NULL DEFAULT 'NEW'
             CHECK (status IN ('NEW', 'IN_PROGRESS', 'CONFIRMED_FRAUD', 'FALSE_POSITIVE')),
    priority TEXT NOT NULL DEFAULT 'MEDIUM' CHECK (priority IN ('LOW', 'MEDIUM', 'HIGH')),
    assignee TEXT,
    opened_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at  TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS cases_status ON cases (status, priority);

CREATE TABLE IF NOT EXISTS case_events (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id TEXT NOT NULL REFERENCES cases (transaction_id) ON DELETE CASCADE,
    ts             TIMESTAMPTZ NOT NULL DEFAULT now(),
    username       TEXT NOT NULL,
    event          TEXT NOT NULL,
    from_value     TEXT,
    to_value       TEXT,
    comment        TEXT
);
CREATE INDEX IF NOT EXISTS case_events_tx ON case_events (transaction_id, ts);

CREATE TABLE IF NOT EXISTS audit_log (
    id       BIGSERIAL PRIMARY KEY,
    ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    username TEXT,
    role     TEXT,
    action   TEXT NOT NULL,
    target   TEXT,
    details  JSONB,
    ip       TEXT
);
CREATE INDEX IF NOT EXISTS audit_ts ON audit_log (ts DESC);

CREATE TABLE IF NOT EXISTS notifications (
    id             BIGSERIAL PRIMARY KEY,
    username       TEXT NOT NULL,
    ts             TIMESTAMPTZ NOT NULL DEFAULT now(),
    level          TEXT NOT NULL DEFAULT 'info'
                   CHECK (level IN ('info', 'success', 'warning', 'danger')),
    title          TEXT NOT NULL,
    body           TEXT NOT NULL,
    transaction_id TEXT,
    read_at        TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (username, ts DESC);

-- Passkeys (WebAuthn) : connexion et validation par empreinte, Face ID, Windows Hello…
CREATE TABLE IF NOT EXISTS passkeys (
    id            BIGSERIAL PRIMARY KEY,
    username      TEXT NOT NULL REFERENCES users (username) ON DELETE CASCADE,
    credential_id TEXT UNIQUE NOT NULL,
    public_key    BYTEA NOT NULL,
    sign_count    BIGINT NOT NULL DEFAULT 0,
    device        TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used     TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS webauthn_challenges (
    id         TEXT PRIMARY KEY,
    username   TEXT,
    purpose    TEXT NOT NULL,
    challenge  BYTEA NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

-- Paiements initiés depuis l'application, en attente de la décision de la couche speed
-- (identifiant de compte pseudonymisé, aucune donnée personnelle en clair)
CREATE TABLE IF NOT EXISTS payment_requests (
    transaction_id TEXT PRIMARY KEY,
    account_key    TEXT NOT NULL,
    type           TEXT NOT NULL,
    amount         DOUBLE PRECISION NOT NULL,
    channel        TEXT,
    location       TEXT,
    submitted_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS payment_requests_account
    ON payment_requests (account_key, submitted_at DESC);

-- Abonnements aux notifications push (Web Push, un par appareil)
CREATE TABLE IF NOT EXISTS push_subscriptions (
    endpoint   TEXT PRIMARY KEY,
    username   TEXT NOT NULL REFERENCES users (username) ON DELETE CASCADE,
    p256dh     TEXT NOT NULL,
    auth       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

# Anciennes versions des tables temps réel (avant les règles métier) : colonnes ajoutées.
MIGRATIONS = [
    f"ALTER TABLE {t} ADD COLUMN IF NOT EXISTS {c} {typ}"
    for t in ("live_scores", "alerts")
    for c, typ in [
        ("channel", "TEXT"),
        ("location", "TEXT"),
        ("prediction", "INTEGER"),
        ("decision", "TEXT"),
        ("decision_reason", "TEXT"),
        ("rule_hits", "TEXT"),
        ("top_factors", "TEXT"),
        ("dest_key", "TEXT"),
    ]
] + [
    "DROP TABLE IF EXISTS alert_feedback",
    # Sécurité des comptes : verrouillage après échecs, double authentification (TOTP)
    "ALTER TABLE users ADD COLUMN IF NOT EXISTS failed_attempts INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE users ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ",
    "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_secret TEXT",
    "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_enabled BOOLEAN NOT NULL DEFAULT FALSE",
    # Confirmation par le titulaire (« Est-ce bien vous ? ») : réponse, biométrie, chronologie
    "ALTER TABLE cases ADD COLUMN IF NOT EXISTS client_answer TEXT",
    "ALTER TABLE cases ADD COLUMN IF NOT EXISTS client_verified BOOLEAN",
    "ALTER TABLE cases ADD COLUMN IF NOT EXISTS client_answered_at TIMESTAMPTZ",
    "ALTER TABLE notifications ADD COLUMN IF NOT EXISTS action TEXT",
    "ALTER TABLE case_events DROP CONSTRAINT IF EXISTS case_events_event_check",
    """ALTER TABLE case_events ADD CONSTRAINT case_events_event_check
       CHECK (event IN ('OPENED', 'STATUS', 'ASSIGN', 'COMMENT', 'CLIENT'))""",
    "DELETE FROM webauthn_challenges WHERE expires_at < now()",
    # Libellé neutre du compte client (le nom réel est lu dans `bank` à l'affichage)
    "UPDATE users SET full_name = 'Titulaire du compte' WHERE full_name = 'Client démonstration'",
]

HISTORY_COLUMNS = (
    "transaction_id, account_key, dest_key, event_ts, type, amount, channel, location, score, "
    "prediction, decision, decision_reason, rule_hits, top_factors, model_version, scored_ts"
)


def refresh_history_view(conn: psycopg.Connection) -> None:
    """Vue `transactions_history` : scores Gold exportés + scores temps réel récents."""
    has_gold = conn.execute("SELECT to_regclass('public.fraud_scores') IS NOT NULL").fetchone()[0]
    if has_gold:
        cols = {
            r[0]
            for r in conn.execute(
                """SELECT column_name FROM information_schema.columns
                   WHERE table_name = 'fraud_scores'"""
            )
        }
        has_gold = "dest_key" in cols
    live = (
        f"SELECT {HISTORY_COLUMNS}, 'speed' AS score_source, NULL::int AS is_fraud FROM live_scores"
    )
    if has_gold:
        sql = (
            f"SELECT {HISTORY_COLUMNS}, score_source, is_fraud FROM fraud_scores "
            f"UNION ALL {live} l WHERE NOT EXISTS "
            "(SELECT 1 FROM fraud_scores f WHERE f.transaction_id = l.transaction_id)"
        )
    else:
        sql = live
    conn.execute("DROP VIEW IF EXISTS transactions_history")
    conn.execute(f"CREATE VIEW transactions_history AS {sql}")


def seed_users(conn: psycopg.Connection) -> None:
    """Comptes initiaux, mots de passe issus de l'environnement (aucun secret dans le code)."""
    seeds = [
        (
            "APP_ADMIN_USER",
            "admin",
            "APP_ADMIN_PASSWORD",
            "Administrateur FraudGuard",
            "admin",
            None,
        ),
        (
            "APP_ANALYST_USER",
            "analyste",
            "APP_ANALYST_PASSWORD",
            "Analyste risque",
            "analyst",
            None,
        ),
        (
            "APP_CLIENT_USER",
            "client",
            "APP_CLIENT_PASSWORD",
            "Titulaire du compte",
            "client",
            os.getenv("APP_CLIENT_ACCOUNT", "ACC-0000042"),
        ),
    ]
    for user_env, default_user, pwd_env, name, role, account in seeds:
        password = os.getenv(pwd_env)
        if not password:
            logger.warning("%s non défini : compte %s non créé", pwd_env, role)
            continue
        conn.execute(
            """INSERT INTO users (username, full_name, password_hash, role, account_id)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT (username) DO NOTHING""",
            (os.getenv(user_env, default_user), name, hash_password(password), role, account),
        )


def init_app_schema(conn: psycopg.Connection) -> None:
    """Crée/migre les tables applicatives, les règles métier et les comptes initiaux."""
    conn.execute(APP_DDL)
    for statement in MIGRATIONS:
        conn.execute(statement)
    conn.execute(WATCHLIST_DDL)
    seed_rules(conn)
    seed_users(conn)
    refresh_history_view(conn)
