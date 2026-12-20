"""Règles métier anti-fraude et décision finale (fonctions pures, partagées batch / speed).

La décision combine deux sources complémentaires :
- le **modèle ML** (score = probabilité de fraude, seuil issu de l'entraînement) ;
- des **règles métier** explicables, paramétrables par l'administrateur (table `business_rules`
  de la base `analytics`, valeurs par défaut ci-dessous), inspirées des pratiques mobile money :
  plafonds, vélocité, nouveau bénéficiaire, vidage de compte, horaires atypiques...

Décision (colonne `decision`) :
- BLOCK   : une règle bloquante est déclenchée, ou score >= seuil du modèle ;
- REVIEW  : une règle de vérification est déclenchée, ou score >= seuil de vigilance ;
- APPROVE : sinon.
`rule_hits` liste les codes des règles déclenchées (justification de la décision, RGPD art. 22).
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

APPROVE, REVIEW, BLOCK = "APPROVE", "REVIEW", "BLOCK"
ACTIONS = (REVIEW, BLOCK)
# Part du seuil du modèle à partir de laquelle une transaction est mise en vérification.
DEFAULT_REVIEW_RATIO = 0.5


@dataclass(frozen=True)
class Rule:
    """Règle métier paramétrable."""

    code: str
    name: str
    description: str
    action: str  # REVIEW | BLOCK
    params: dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    severity: int = 1  # 1 (faible) à 3 (élevée), pour l'ordre d'affichage

    def to_dict(self) -> dict[str, Any]:
        """Sérialisation (API, base)."""
        return asdict(self)


DEFAULT_RULES: list[Rule] = [
    Rule(
        "R01_PLAFOND",
        "Dépassement du plafond journalier",
        "Le montant sortant dépasse le plafond journalier du compte (multiplié par le facteur).",
        BLOCK,
        # Plafonds simulés (Faker) : sans rapport d'échelle avec les montants de PaySim
        {"factor": 1.0, "include_paysim": False},
        severity=3,
    ),
    Rule(
        "R02_COMPTE_BLOQUE",
        "Compte bloqué ou clôturé",
        "Le compte émetteur n'est pas actif dans le référentiel bancaire (CDC).",
        BLOCK,
        {},
        severity=3,
    ),
    Rule(
        "R03_MONTANT_ELEVE",
        "Montant élevé",
        "Virement ou retrait d'un montant supérieur ou égal au seuil.",
        REVIEW,
        {"min_amount": 500000.0, "types": ["TRANSFER", "CASH_OUT"]},
        severity=2,
    ),
    Rule(
        "R04_VELOCITE",
        "Vélocité anormale",
        "Nombre de transactions du compte dans l'heure précédente supérieur ou égal au seuil.",
        REVIEW,
        {"max_tx_1h": 5},
        severity=2,
    ),
    Rule(
        "R05_NOUVEAU_BENEFICIAIRE",
        "Nouveau bénéficiaire et montant important",
        "Premier envoi vers ce bénéficiaire pour un montant supérieur ou égal au seuil.",
        REVIEW,
        {"min_amount": 500000.0, "types": ["TRANSFER", "CASH_OUT", "PAYMENT", "DEBIT"]},
        severity=2,
    ),
    Rule(
        "R06_VIDAGE_COMPTE",
        "Vidage du compte",
        "Virement ou retrait compris entre la part indiquée et la totalité du solde disponible.",
        REVIEW,
        {"min_ratio": 0.95, "min_amount": 10000.0, "types": ["TRANSFER", "CASH_OUT"]},
        severity=3,
    ),
    Rule(
        "R07_HORAIRE_NOCTURNE",
        "Opération nocturne",
        "Virement ou retrait entre les heures indiquées (UTC), de montant au moins égal au seuil.",
        REVIEW,
        {
            "start_hour": 0,
            "end_hour": 5,
            "min_amount": 20000.0,
            "types": ["TRANSFER", "CASH_OUT"],
        },
        severity=1,
    ),
    Rule(
        "R08_NOUVEAU_CLIENT",
        "Client récent",
        "Client de moins de N jours effectuant une opération importante.",
        REVIEW,
        {"max_tenure_days": 30, "min_amount": 20000.0},
        severity=1,
    ),
    Rule(
        "R09_LISTE_NOIRE",
        "Compte ou bénéficiaire en liste noire",
        "L'émetteur ou le bénéficiaire figure sur la liste noire gérée par l'équipe risque.",
        BLOCK,
        {},
        severity=3,
    ),
]
WHITELIST_CODE = "W01_LISTE_BLANCHE"


@dataclass(frozen=True)
class Watchlists:
    """Listes noire / blanche, sous forme de clés pseudonymisées (SHA-256 salé, comme Silver)."""

    black_accounts: frozenset[str] = frozenset()
    black_beneficiaries: frozenset[str] = frozenset()
    white_beneficiaries: frozenset[str] = frozenset()


def _col(df: DataFrame, name: str, default: Any) -> Column:
    """Colonne si présente, sinon valeur par défaut (features calculées avant ajout de la règle)."""
    return F.coalesce(F.col(name), F.lit(default)) if name in df.columns else F.lit(default)


def _in(df: DataFrame, column: str, keys: frozenset[str]) -> Column:
    return _col(df, column, "").isin(*sorted(keys)) if keys else F.lit(False)


def rule_condition(rule: Rule, df: DataFrame, lists: Watchlists | None = None) -> Column:
    """Condition Spark d'une règle (booléen non nul)."""
    lists = lists or Watchlists()
    p = rule.params
    amount = _col(df, "amount", 0.0)
    tx_type = _col(df, "type", "")
    types = p.get("types")
    in_types = tx_type.isin(*types) if types else F.lit(True)
    code = rule.code
    if code == "R01_PLAFOND":
        over = _col(df, "amount_to_limit", 0.0) > F.lit(float(p.get("factor", 1.0)))
        # `step` n'est renseigné que pour les transactions issues de PaySim
        in_scope = F.lit(True)
        if not p.get("include_paysim", True) and "step" in df.columns:
            in_scope = F.col("step").isNull()
        cond = over & in_scope & (tx_type != "CASH_IN")  # un dépôt ne consomme pas le plafond
    elif code == "R02_COMPTE_BLOQUE":
        cond = _col(df, "account_status", "ACTIVE").isin("BLOCKED", "CLOSED")
    elif code == "R03_MONTANT_ELEVE":
        cond = in_types & (amount >= F.lit(float(p["min_amount"])))
    elif code == "R04_VELOCITE":
        cond = _col(df, "tx_count_1h", 0) >= F.lit(int(p["max_tx_1h"]))
    elif code == "R05_NOUVEAU_BENEFICIAIRE":
        cond = (
            in_types
            & (_col(df, "is_new_beneficiary", 0) == 1)
            & (amount >= F.lit(float(p["min_amount"])))
        )
    elif code == "R06_VIDAGE_COMPTE":
        balance = _col(df, "old_balance_orig", 0.0)
        cond = (
            in_types
            & (balance > 0)
            & (amount >= F.lit(float(p["min_amount"])))
            & (amount >= balance * F.lit(float(p["min_ratio"])))
            # Montant supérieur au solde : incohérence de PaySim, pas un vidage (tolérance 0,1 %)
            & (amount <= balance * F.lit(1.001))
        )
    elif code == "R07_HORAIRE_NOCTURNE":
        hour = _col(df, "hour_of_day", 12)
        cond = (
            in_types
            & hour.between(int(p["start_hour"]), int(p["end_hour"]))
            & (amount >= F.lit(float(p["min_amount"])))
        )
    elif code == "R08_NOUVEAU_CLIENT":
        cond = (_col(df, "customer_tenure_days", 10_000) < F.lit(int(p["max_tenure_days"]))) & (
            amount >= F.lit(float(p["min_amount"]))
        )
    elif code == "R09_LISTE_NOIRE":
        cond = _in(df, "account_key", lists.black_accounts) | _in(
            df, "dest_key", lists.black_beneficiaries
        )
    else:
        logger.warning("Règle inconnue ignorée : %s", code)
        cond = F.lit(False)
    return F.coalesce(cond, F.lit(False))


def apply_rules(
    df: DataFrame,
    rules: list[Rule],
    threshold: float,
    review_threshold: float | None = None,
    score_col: str = "score",
    lists: Watchlists | None = None,
) -> DataFrame:
    """Ajoute `rule_hits` (codes déclenchés), `decision` et `decision_reason`.

    Bénéficiaire en liste blanche : les règles de VÉRIFICATION et le score de vigilance sont
    neutralisés (décision APPROVE), mais jamais une règle bloquante ni un score >= seuil.
    """
    lists = lists or Watchlists()
    active = [r for r in rules if r.enabled]
    review_threshold = (
        threshold * DEFAULT_REVIEW_RATIO if review_threshold is None else review_threshold
    )
    hits = (
        F.array(*[F.when(rule_condition(r, df, lists), F.lit(r.code)) for r in active])
        if active
        else (F.array().cast("array<string>"))
    )
    blocking = [r.code for r in active if r.action == BLOCK]
    out = df.withColumn("rule_hits", F.filter(hits, lambda c: c.isNotNull()))
    has_block = F.exists("rule_hits", lambda c: c.isin(*blocking)) if blocking else F.lit(False)
    score = F.coalesce(F.col(score_col), F.lit(0.0))
    trusted = _in(df, "dest_key", lists.white_beneficiaries)
    decision = (
        F.when(has_block | (score >= F.lit(threshold)), F.lit(BLOCK))
        .when(trusted, F.lit(APPROVE))
        .when((F.size("rule_hits") > 0) | (score >= F.lit(review_threshold)), F.lit(REVIEW))
        .otherwise(F.lit(APPROVE))
    )
    out = out.withColumn(
        "rule_hits",
        F.when(trusted, F.concat("rule_hits", F.array(F.lit(WHITELIST_CODE)))).otherwise(
            F.col("rule_hits")
        ),
    )
    reason = (
        F.when(has_block, F.lit("règle bloquante"))
        .when(score >= F.lit(threshold), F.lit("score du modèle"))
        .when(trusted, F.lit("bénéficiaire de confiance"))
        .when(F.size("rule_hits") > 0, F.lit("règle de vérification"))
        .when(score >= F.lit(review_threshold), F.lit("score de vigilance"))
        .otherwise(F.lit("aucun signal"))
    )
    return out.withColumn("decision", decision).withColumn("decision_reason", reason)


# --------------------------------------------------------------------------- persistance
RULES_DDL = """
CREATE TABLE IF NOT EXISTS business_rules (
    code        TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT NOT NULL,
    action      TEXT NOT NULL CHECK (action IN ('REVIEW', 'BLOCK')),
    params      JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled     BOOLEAN NOT NULL DEFAULT TRUE,
    severity    INTEGER NOT NULL DEFAULT 1,
    updated_by  TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def seed_rules(conn: Any) -> None:
    """Insère les règles par défaut absentes (n'écrase jamais un paramétrage existant)."""
    conn.execute(RULES_DDL)
    for r in DEFAULT_RULES:
        conn.execute(
            """INSERT INTO business_rules (code, name, description, action, params, enabled,
                                           severity, updated_by)
               VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, 'system')
               ON CONFLICT (code) DO NOTHING""",
            (r.code, r.name, r.description, r.action, json.dumps(r.params), r.enabled, r.severity),
        )


def load_rules(dsn: str) -> list[Rule]:
    """Règles paramétrées en base ; règles par défaut si la base est indisponible."""
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=3) as conn:
            seed_rules(conn)
            conn.commit()
            rows = conn.execute(
                """SELECT code, name, description, action, params, enabled, severity
                   FROM business_rules ORDER BY code"""
            ).fetchall()
        return [Rule(r[0], r[1], r[2], r[3], dict(r[4]), bool(r[5]), int(r[6])) for r in rows]
    except Exception as exc:  # noqa: BLE001 - repli explicite et journalisé
        logger.warning("Règles métier par défaut utilisées (base indisponible : %s)", exc)
        return list(DEFAULT_RULES)


WATCHLIST_DDL = """
CREATE TABLE IF NOT EXISTS watchlists (
    id          SERIAL PRIMARY KEY,
    list_type   TEXT NOT NULL CHECK (list_type IN ('BLACK', 'WHITE')),
    entity_type TEXT NOT NULL CHECK (entity_type IN ('ACCOUNT', 'BENEFICIARY')),
    value_key   TEXT NOT NULL,
    label       TEXT NOT NULL,
    reason      TEXT,
    created_by  TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ,
    UNIQUE (list_type, entity_type, value_key)
);
"""


def load_watchlists(dsn: str) -> Watchlists:
    """Entrées actives (non expirées) des listes ; listes vides si la base est indisponible."""
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=3) as conn:
            conn.execute(WATCHLIST_DDL)
            conn.commit()
            rows = conn.execute(
                """SELECT list_type, entity_type, value_key FROM watchlists
                   WHERE expires_at IS NULL OR expires_at > now()"""
            ).fetchall()
    except Exception as exc:  # noqa: BLE001 - repli explicite et journalisé
        logger.warning("Listes noire/blanche indisponibles (%s)", exc)
        return Watchlists()
    pick = lambda lt, et: frozenset(r[2] for r in rows if r[0] == lt and r[1] == et)  # noqa: E731
    return Watchlists(
        black_accounts=pick("BLACK", "ACCOUNT"),
        black_beneficiaries=pick("BLACK", "BENEFICIARY"),
        white_beneficiaries=pick("WHITE", "BENEFICIARY"),
    )
