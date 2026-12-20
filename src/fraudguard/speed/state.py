"""État en mémoire de la couche speed : évite toute lecture Delta pendant la décision.

Alimenté au démarrage par Silver, puis par les transactions traitées (toutes passent par ce job).
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import numpy as np
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

HISTORY = timedelta(hours=1)  # même durée que la fenêtre de common/features.py


def _encode(value: Any) -> str:
    if isinstance(value, datetime):  # PySpark renvoie des dates naïves en heure locale
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(type(value).__name__)


class LocalTable:
    """Petite table en mémoire dont le contenu change sans reconstruire le plan Spark.

    Décrire le plan de scoring depuis Python coûte des milliers d'appels à la JVM (4 s) : il est
    construit une seule fois sur `frame`, et chaque micro-batch ne fait que `fill()`. Le contenu
    (JSON) passe par une propriété de la JVM, relue à chaque exécution par `java_method`, qui est
    non déterministe : Spark ne met pas le résultat en cache. Aucun processus Python n'est démarré
    (`createDataFrame(liste)` en lance un par partition). Valable en mode local (driver unique).
    """

    def __init__(self, spark: SparkSession, name: str, schema: StructType) -> None:
        self._system = spark._jvm.java.lang.System
        self._key = f"fraudguard.speed.{name}"
        self._names = schema.names
        self.fill([])
        content = F.expr(f"java_method('java.lang.System', 'getProperty', '{self._key}')")
        self.frame: DataFrame = (
            spark.range(0, 1, 1, 1)
            .select(content.alias("content"))
            .select(F.inline(F.from_json("content", ArrayType(schema))))
        )

    def fill(self, rows: Iterable[Any]) -> None:
        """Remplace le contenu de la table."""
        records = [dict(zip(self._names, row, strict=True)) for row in rows]
        self._system.setProperty(self._key, json.dumps(records, default=_encode))


class BeneficiaryIndex:
    """Couples compte/bénéficiaire connus (empreinte 64 bits) et date de leur premier envoi."""

    def __init__(self, pairs: np.ndarray, first_ms: np.ndarray) -> None:
        order = np.lexsort((first_ms, pairs))
        self._pairs, start = np.unique(pairs[order], return_index=True)
        self._first_ms = first_ms[order][start]
        self._recent: dict[int, int] = {}

    def __len__(self) -> int:
        return len(self._pairs) + len(self._recent)

    def seen(self, pair: int, before_ms: int) -> bool:
        """Vrai si le couple a déjà été vu strictement avant `before_ms`."""
        if self._recent.get(pair, before_ms) < before_ms:
            return True
        i = int(np.searchsorted(self._pairs, pair))
        return bool(
            i < len(self._pairs) and self._pairs[i] == pair and self._first_ms[i] < before_ms
        )

    def add(self, pair: int, ms: int) -> None:
        """Enregistre un envoi (garde la date la plus ancienne)."""
        self._recent[pair] = min(ms, self._recent.get(pair, ms))


class RecentTransactions:
    """Transactions de la dernière heure, par compte (calcul de la vélocité)."""

    def __init__(self, rows: Iterable[Row] = ()) -> None:
        self._by_account: dict[str, list[Row]] = defaultdict(list)
        self.add(rows)

    def add(self, rows: Iterable[Row]) -> None:
        """Ajoute des transactions traitées."""
        for row in rows:
            self._by_account[row["account_key"]].append(row)

    def before(self, batch: Sequence[Row]) -> list[Row]:
        """Historique utile au micro-batch : ses comptes, depuis son début moins une heure."""
        since = min(r["event_ts"] for r in batch) - HISTORY
        ids = {r["transaction_id"] for r in batch}
        return [
            row
            for account in {r["account_key"] for r in batch}
            for row in self._by_account.get(account, [])
            if row["event_ts"] >= since and row["transaction_id"] not in ids
        ]

    def prune(self, now: datetime) -> None:
        """Oublie les transactions de plus de deux heures (marge pour les retards)."""
        limit = now - 2 * HISTORY
        for account in list(self._by_account):
            kept = [r for r in self._by_account[account] if r["event_ts"] >= limit]
            if kept:
                self._by_account[account] = kept
            else:
                del self._by_account[account]
