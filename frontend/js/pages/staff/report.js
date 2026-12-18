// Rapport d'activité anti-fraude sur une période, mis en page pour l'impression (PDF).
import { api } from "../../lib/api.js";
import { barChart } from "../../lib/charts.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int, label, mad, pct, short } from "../../lib/format.js";
import { kpi, table } from "../../lib/ui.js";
import { riskBadge } from "./account.js";

export async function report(view) {
  view.innerHTML = `<div class="card no-print"><form class="filters" id="f">
      <label>Du<input type="date" name="date_from"></label><label>Au<input type="date" name="date_to"></label>
      <div class="actions"><button class="btn primary" type="submit">Générer</button><button class="btn" type="button" id="print">Imprimer / PDF</button></div>
    </form></div><div id="rep" class="report"></div>`;
  const load = async () => {
    const query = Object.fromEntries(new FormData($("#f")));
    $("#rep").innerHTML = render(await api("/api/reports/summary", { query }), query);
  };
  $("#f").addEventListener("submit", (e) => { e.preventDefault(); load(); });
  $("#print").onclick = () => window.print();
  await load();
}

function render(r, q) {
  const t = r.totals;
  const closed = (r.cases.CONFIRMED_FRAUD || 0) + (r.cases.FALSE_POSITIVE || 0);
  const period = q.date_from || q.date_to
    ? `du ${q.date_from || "début"} au ${q.date_to || "aujourd'hui"}`
    : `du ${dt(t.first_ts)} au ${dt(t.last_ts)}`;
  return `<div class="card">
    <div class="report-head"><img src="/static/assets/icon.svg" width="40" height="40" alt="">
      <div><h2>Rapport d'activité anti-fraude</h2><div class="muted small">Période ${esc(period)} · édité le ${new Date().toLocaleString("fr-FR")}</div></div></div>
    <div class="kpis mt">${[
      kpi("Transactions analysées", int(t.nb), mad(t.volume)),
      kpi("Bloquées", int(t.blocked), mad(t.blocked_amount), "danger"),
      kpi("Mises en vérification", int(t.review), "", "warn"),
      kpi("Fraudes (étiquette)", int(t.frauds), mad(t.fraud_amount)),
      kpi("Fraudes interceptées", int(t.frauds_caught), `taux ${pct(t.frauds ? t.frauds_caught / t.frauds : null)}`, "ok"),
      kpi("Dossiers clôturés", int(closed), `${int(r.cases.CONFIRMED_FRAUD || 0)} fraudes · ${int(r.cases.FALSE_POSITIVE || 0)} faux positifs`),
    ].join("")}</div>
    <h3 class="mt">Évolution quotidienne</h3>
    <div class="chart">${barChart(r.daily.map((d) => ({ label: String(d.day).slice(5), blocked: d.blocked, frauds: d.frauds })),
      [{ key: "frauds", label: "Fraudes", color: "#94a3b8" }, { key: "blocked", label: "Bloquées", color: "#dc2626" }], { height: 180 })}</div>
    <div class="grid g2 mt">
      <div><h3>Par type d'opération</h3>${table([
        { label: "Type", html: (x) => esc(label(x.type)) }, { label: "Transactions", r: true, html: (x) => int(x.nb) },
        { label: "Bloquées", r: true, html: (x) => int(x.blocked) }, { label: "À vérifier", r: true, html: (x) => int(x.review) },
        { label: "Fraudes", r: true, html: (x) => int(x.frauds) },
      ], r.by_type)}</div>
      <div><h3>Règles métier</h3>${table([
        { label: "Règle", key: "code" }, { label: "Déclenchements", r: true, html: (x) => int(x.hits) },
        { label: "Vraies fraudes", r: true, html: (x) => `${int(x.true_frauds)} (${pct(x.true_frauds / Math.max(x.hits, 1))})` },
      ], r.rules)}</div>
    </div>
    <h3 class="mt">Comptes les plus risqués</h3>${table([
      { label: "Compte (pseudonyme)", html: (a) => `<span class="mono">${esc(short(a.account_key, 18))}</span>` },
      { label: "Risque", html: (a) => riskBadge(a.risk_score, a.risk_level) }, { label: "Opérations", r: true, html: (a) => int(a.nb_tx) },
      { label: "Bloquées", r: true, html: (a) => int(a.blocked) }, { label: "Volume", r: true, html: (a) => mad(a.volume) },
    ], r.risky_accounts, { empty: "Aucun compte à risque" })}
    <p class="small muted mt">Données pseudonymisées (aucune donnée personnelle). Source : couche Gold (batch, fait foi) et couche speed (temps réel).
    Document généré par FraudGuard.</p></div>`;
}
