"""Score de risque d'un compte (0-100) sur ses 30 derniers jours d'activité.

Score additif et explicable (pondération experte, non apprise) :
    35 × score maximal du modèle
  + 25 si au moins une opération bloquée   (plein à 2 blocages)
  + 15 si au moins une mise en vérification (plein à 3)
  + 25 si une fraude a été confirmée par un analyste
Niveaux : élevé ≥ 60, moyen ≥ 30, faible sinon.
"""

from __future__ import annotations

from typing import Any

import psycopg

from fraudguard.api.core.deps import rows

RISK_SQL = """
WITH ref AS (SELECT coalesce(max(event_ts), now()) AS t FROM transactions_history),
agg AS (
    SELECT h.account_key,
           count(*) AS nb_tx,
           sum(h.amount) AS volume,
           max(h.score) AS max_score,
           avg(h.score) AS avg_score,
           count(*) FILTER (WHERE h.decision = 'BLOCK') AS blocked,
           count(*) FILTER (WHERE h.decision = 'REVIEW') AS review,
           count(*) FILTER (WHERE c.status = 'CONFIRMED_FRAUD') AS confirmed,
           max(h.event_ts) AS last_tx
    FROM transactions_history h
    LEFT JOIN cases c USING (transaction_id), ref
    WHERE h.event_ts >= ref.t - interval '30 days' {where}
    GROUP BY h.account_key
)
SELECT *, round(least(100,
        35 * coalesce(max_score, 0)
      + 25 * least(blocked, 2) / 2.0
      + 15 * least(review, 3) / 3.0
      + 25 * (confirmed > 0)::int)::numeric, 1) AS risk_score
FROM agg
"""


def risk_level(score: float) -> str:
    """Niveau lisible du score de risque."""
    return "HIGH" if score >= 60 else "MEDIUM" if score >= 30 else "LOW"


def top_risky_accounts(
    conn: psycopg.Connection, min_score: float = 30, limit: int = 50
) -> list[dict[str, Any]]:
    """Comptes dont le score de risque dépasse `min_score`, du plus risqué au moins risqué."""
    items = rows(
        conn,
        f"SELECT * FROM ({RISK_SQL.format(where='')}) r WHERE risk_score >= %s "  # noqa: S608
        "ORDER BY risk_score DESC, volume DESC LIMIT %s",
        [min_score, limit],
    )
    for item in items:
        item["risk_level"] = risk_level(float(item["risk_score"]))
    return items


def account_risk(conn: psycopg.Connection, key: str) -> dict[str, Any]:
    """Indicateurs et score de risque d'un compte pseudonymisé."""
    stats = rows(conn, RISK_SQL.format(where="AND h.account_key = %s"), [key])
    profile: dict[str, Any] = stats[0] if stats else {"account_key": key, "risk_score": 0}
    profile["risk_level"] = risk_level(float(profile.get("risk_score") or 0))
    return profile
