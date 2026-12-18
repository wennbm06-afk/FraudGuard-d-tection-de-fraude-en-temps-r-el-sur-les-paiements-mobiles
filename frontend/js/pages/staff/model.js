// Modèle ML : champion en production (MLflow) et comparaison des expériences avec / sans soldes.
import { api } from "../../lib/api.js";
import { COLORS, barChart } from "../../lib/charts.js";
import { esc } from "../../lib/dom.js";
import { int, pct, short } from "../../lib/format.js";
import { badge, table } from "../../lib/ui.js";

const EXPERIMENT_COLUMNS = [
  { label: "Modèle", html: (e) => esc(e.model.toUpperCase()) },
  { label: "Déséquilibre", key: "imbalance" },
  { label: "Soldes", html: (e) => (e.with_balance ? badge("REVIEW", "avec (fuite)") : badge("APPROVE", "sans")) },
  { label: "AUC-PR", r: true, html: (e) => e.auc_pr.toFixed(4) },
  { label: "Précision", r: true, html: (e) => pct(e.precision) },
  { label: "Rappel", r: true, html: (e) => pct(e.recall) },
  { label: "Seuil", r: true, html: (e) => e.threshold.toFixed(3) },
  { label: "VP / FP / FN", r: true, html: (e) => `${int(e.tp)} / ${int(e.fp)} / ${int(e.fn)}` },
];

function championCard(m) {
  const status = m.version ? badge("APPROVE", `v${m.version} en production`) : badge("REVIEW", "aucun champion");
  const fact = (k, v) => `<div><dt>${k}</dt><dd>${v}</dd></div>`;
  const facts = m.error ? `<p class="muted">${esc(m.error)}</p>` : `<dl class="facts">
      ${fact("Registry", `${esc(m.name)}@${esc(m.alias)}`)}${fact("Algorithme", esc(m.params?.model || "–").toUpperCase())}
      ${fact("Seuil de décision", m.tags?.threshold ? Number(m.tags.threshold).toFixed(3) : "–")}
      ${fact("Features de solde", m.tags?.with_balance === "True" ? "oui" : "non (sans fuite)")}
      ${fact("AUC-PR", m.metrics?.auc_pr?.toFixed(4) ?? "–")}${fact("Rappel / précision", `${pct(m.metrics?.recall)} / ${pct(m.metrics?.precision)}`)}
      ${fact("Lignes d'entraînement", int(+m.params?.train_rows || null))}${fact("Run MLflow", `<span class="mono">${esc(short(m.run_id, 16))}</span>`)}</dl>`;
  return `<div class="card"><div class="card-head"><h2>Modèle champion</h2>${status}</div>${facts}
    <p class="small muted">Le modèle est rechargé à chaud par la couche speed lorsque l'alias <code>champion</code> change
    (réentraînement nocturne Airflow, promotion si meilleure AUC-PR).</p></div>`;
}

function leakageCard(exps) {
  const bars = exps.map((e) => ({ label: `${e.model}-${e.with_balance ? "avec" : "sans"}`, auc: Math.round(e.auc_pr * 1000) }));
  return `<div class="card"><h2>Fuite de données (soldes PaySim)</h2>
    <p class="small">Les colonnes de solde de PaySim trahissent la fraude (le compte est vidé). Le champion est donc choisi parmi
    les modèles <b>sans</b> features de solde ; les règles métier (R06 vidage de compte) exploitent ce signal de façon explicable et paramétrable.</p>
    ${barChart(bars, [{ key: "auc", label: "AUC-PR × 1000", color: COLORS.blue }], { height: 170 })}</div>`;
}

export async function model(view) {
  const m = await api("/api/model");
  const exps = m.experiments || [];
  view.innerHTML = `<div class="grid g2">${championCard(m)}${leakageCard(exps)}</div>
    <div class="card mt"><h2>Expériences (MLflow)</h2>${table(EXPERIMENT_COLUMNS, exps, { empty: "Aucune expérience : lancer python -m fraudguard.ml.train" })}</div>`;
}
