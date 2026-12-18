"""Explicabilité locale du score : principaux facteurs de risque de chaque transaction.

Approche légère et indépendante de l'algorithme (pas de SHAP, coûteux en streaming) :
contribution_i = poids_i x |z_i|, avec z_i = (x_i - moyenne_i) / écart-type_i sur l'historique et
poids_i = importance de la feature dans le modèle (featureImportances pour RF/GBT,
|coefficient| x écart-type pour la régression logistique). Les `k` plus fortes contributions
forment `top_factors` (ex. « montant élevé », « vélocité élevée »).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from fraudguard.common.features import feature_columns

# Libellés métier (valeur au-dessus / en dessous de la moyenne)
FACTOR_LABELS: dict[str, tuple[str, str]] = {
    "amount": ("montant élevé", "montant faible"),
    "hour_of_day": ("heure tardive", "heure matinale"),
    "tx_count_1h": ("vélocité élevée (1 h)", "activité faible"),
    "tx_amount_1h": ("volume élevé sur 1 h", "volume faible sur 1 h"),
    "is_new_beneficiary": ("nouveau bénéficiaire", "bénéficiaire habituel"),
    "dest_is_merchant": ("bénéficiaire marchand", "bénéficiaire particulier"),
    "customer_tenure_days": ("client ancien", "client récent"),
    "amount_to_limit": ("proche du plafond", "loin du plafond"),
    "old_balance_orig": ("solde initial élevé", "solde initial faible"),
    "new_balance_orig": ("solde final élevé", "compte vidé"),
    "old_balance_dest": ("solde bénéficiaire élevé", "bénéficiaire sans solde"),
    "new_balance_dest": ("solde bénéficiaire final élevé", "solde bénéficiaire inchangé"),
    "amount_to_balance_ratio": ("montant élevé vs solde", "montant faible vs solde"),
    "balance_error_orig": ("incohérence de solde émetteur", "incohérence de solde émetteur"),
    "balance_error_dest": (
        "incohérence de solde bénéficiaire",
        "incohérence de solde bénéficiaire",
    ),
}


@dataclass(frozen=True)
class Explainer:
    """Poids et statistiques de référence des features numériques."""

    names: tuple[str, ...]
    means: tuple[float, ...]
    stds: tuple[float, ...]
    weights: tuple[float, ...]


def build_explainer(model: PipelineModel, reference: DataFrame, with_balance: bool) -> Explainer:
    """Construit l'explicateur à partir du modèle et d'un échantillon de référence (features)."""
    names = feature_columns(with_balance)
    present = [n for n in names if n in reference.columns]
    aggs = [F.avg(F.col(n).cast("double")).alias(f"m_{n}") for n in present] + [
        F.stddev(F.col(n).cast("double")).alias(f"s_{n}") for n in present
    ]
    row = reference.agg(*aggs).first().asDict() if present else {}
    means = [float(row.get(f"m_{n}") or 0.0) for n in names]
    stds = [float(row.get(f"s_{n}") or 0.0) or 1.0 for n in names]
    clf = model.stages[-1]
    # Les features numériques sont les premières entrées du VectorAssembler (même ordre).
    if hasattr(clf, "featureImportances"):
        raw = clf.featureImportances.toArray()[: len(names)]
        weights = [float(w) for w in raw]
    elif hasattr(clf, "coefficients"):
        raw = clf.coefficients.toArray()[: len(names)]
        weights = [abs(float(w)) * s for w, s in zip(raw, stds, strict=True)]
    else:
        weights = [1.0] * len(names)
    return Explainer(tuple(names), tuple(means), tuple(stds), tuple(weights))


def add_top_factors(df: DataFrame, explainer: Explainer | None, k: int = 3) -> DataFrame:
    """Ajoute `top_factors` (array<string>) : les k facteurs qui pèsent le plus sur le score."""
    if explainer is None:
        return df.withColumn("top_factors", F.array().cast("array<string>"))
    items = []
    for name, mean, std, weight in zip(
        explainer.names, explainer.means, explainer.stds, explainer.weights, strict=True
    ):
        if name not in df.columns or weight <= 0:
            continue
        z = (F.coalesce(F.col(name).cast("double"), F.lit(mean)) - F.lit(mean)) / F.lit(std)
        high, low = FACTOR_LABELS.get(name, (f"{name} élevé", f"{name} faible"))
        items.append(
            F.struct(
                (F.abs(z) * F.lit(weight)).alias("c"),
                F.when(z >= 0, F.lit(high)).otherwise(F.lit(low)).alias("label"),
            )
        )
    if not items:
        return df.withColumn("top_factors", F.array().cast("array<string>"))
    ranked = F.sort_array(F.array(*items), asc=False)
    significant = F.filter(ranked, lambda s: s["c"] > F.lit(0.01))
    return df.withColumn(
        "top_factors", F.slice(F.transform(significant, lambda s: s["label"]), 1, k)
    )
