"""Tableau de bord de l'équipe risque : KPI, cube OLAP, efficacité des règles, modèle."""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, Query, Request

from fraudguard.api.core.deps import STAFF, User, db, rows
from fraudguard.api.services.model_info import champion_info

router = APIRouter(prefix="/api", tags=["tableau de bord"])

# Niveau du cube -> (grouping_id calculé par GROUP BY CUBE en Gold, dimensions affichées)
CUBE_LEVELS = {
    "type": (7, ["type"]),
    "hour": (3, ["type", "hour_of_day"]),
    "segment": (13, ["segment"]),
    "region": (14, ["region"]),
    "segment_region": (12, ["segment", "region"]),
}
KPI_SUMS = (
    "nb_transactions",
    "nb_frauds",
    "frauds_detected",
    "false_positives",
    "blocked_amount",
    "fraud_amount",
    "nb_blocked",
    "nb_review",
    "speed_scores",
    "batch_scores",
)


@router.get("/kpi")
def kpi(_: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)) -> dict[str, Any]:
    """KPI quotidiens (gold.kpi_daily), totaux et activité temps réel des dernières 24 h."""
    days = rows(conn, "SELECT * FROM kpi_daily ORDER BY event_date")
    totals: dict[str, Any] = {key: sum((d.get(key) or 0) for d in days) for key in KPI_SUMS}
    totals["detection_rate"] = round(totals["frauds_detected"] / max(totals["nb_frauds"], 1), 4)
    totals["precision"] = round(
        totals["frauds_detected"] / max(totals["frauds_detected"] + totals["false_positives"], 1),
        4,
    )
    p95 = [d["latency_p95_s"] for d in days if d.get("latency_p95_s") is not None]
    totals["latency_p95_s"] = max(p95) if p95 else None
    cases = rows(conn, "SELECT status, count(*) AS n FROM cases GROUP BY status")
    totals["cases"] = {c["status"]: c["n"] for c in cases}
    live = rows(
        conn,
        """SELECT count(*) AS nb,
                  count(*) FILTER (WHERE decision = 'BLOCK') AS blocked,
                  count(*) FILTER (WHERE decision = 'REVIEW') AS review,
                  coalesce(sum(amount) FILTER (WHERE decision = 'BLOCK'), 0) AS blocked_amount,
                  percentile_cont(0.95) WITHIN GROUP (
                      ORDER BY extract(epoch FROM scored_ts - event_ts)) AS latency_p95_s
           FROM live_scores WHERE received_at >= now() - interval '24 hours'""",
    )
    return {"totals": totals, "days": days, "live_24h": live[0] if live else {}}


@router.get("/cube")
def cube(
    level: str = Query("type", enum=list(CUBE_LEVELS)),
    type: str | None = None,
    _: User = Depends(STAFF),
    conn: psycopg.Connection = Depends(db),
) -> list[dict[str, Any]]:
    """Coupe du cube OLAP (gold.fraud_cube) au niveau demandé."""
    gid, dims = CUBE_LEVELS[level]
    where, params = "grouping_id = %s", [gid]
    if type and "type" in dims:
        where += " AND type = %s"
        params.append(type)
    order = "type, hour_of_day" if level == "hour" else "fraud_amount DESC"
    return rows(
        conn,
        f"""SELECT {", ".join(dims)}, nb_transactions, nb_frauds, total_amount, fraud_amount,
                   fraud_rate FROM fraud_cube WHERE {where} ORDER BY {order} LIMIT 300""",  # noqa: S608 - colonnes en liste blanche
        params,
    )


@router.get("/stats/rules")
def rule_stats(_: User = Depends(STAFF), conn: psycopg.Connection = Depends(db)) -> list[dict]:
    """Déclenchements par règle métier et part de vraies fraudes / verdicts d'analystes.

    Historique pré-calculé à l'export (`rule_stats`), complété par les scores temps réel récents.
    """
    has_stats = conn.execute("SELECT to_regclass('public.rule_stats') IS NOT NULL AS ok").fetchone()
    if has_stats["ok"]:
        history = "SELECT code, hits, true_frauds FROM rule_stats"
        recent = (
            "WHERE NOT EXISTS (SELECT 1 FROM fraud_scores f "
            "WHERE f.transaction_id = l.transaction_id)"
        )
    else:  # aucun export Gold : temps réel seul
        history = "SELECT NULL::text AS code, 0::bigint AS hits, 0::bigint AS true_frauds LIMIT 0"
        recent = ""
    return rows(
        conn,
        f"""WITH counts AS (
              {history}
              UNION ALL
              SELECT code, count(*), 0 FROM live_scores l
              CROSS JOIN LATERAL unnest(string_to_array(nullif(l.rule_hits, ''), ',')) AS code
              {recent} GROUP BY code
            ), verdicts AS (
              SELECT code,
                     count(*) FILTER (WHERE c.status = 'CONFIRMED_FRAUD') AS confirmed,
                     count(*) FILTER (WHERE c.status = 'FALSE_POSITIVE') AS false_positives
              FROM cases c JOIN transactions_history h USING (transaction_id)
              CROSS JOIN LATERAL unnest(string_to_array(nullif(h.rule_hits, ''), ',')) AS code
              WHERE c.status IN ('CONFIRMED_FRAUD', 'FALSE_POSITIVE') GROUP BY code
            )
            SELECT n.code, sum(n.hits)::bigint AS hits, sum(n.true_frauds)::bigint AS true_frauds,
                   coalesce(max(v.confirmed), 0) AS confirmed,
                   coalesce(max(v.false_positives), 0) AS false_positives
            FROM counts n LEFT JOIN verdicts v USING (code)
            GROUP BY n.code ORDER BY hits DESC""",  # noqa: S608 - fragments fixes
    )


@router.get("/model")
def model_info(request: Request, _: User = Depends(STAFF)) -> dict[str, Any]:
    """Modèle champion (registry MLflow) et comparaison des expériences."""
    return champion_info(request.app.state.settings)
