// Tableau de bord : KPI consolidés (batch + temps réel), décisions, règles, flux en direct.
import { api } from "../../lib/api.js";
import { COLORS, barChart, donut, hbars } from "../../lib/charts.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int, label, mad, pct } from "../../lib/format.js";
import { badge, kpi, scoreBar, table } from "../../lib/ui.js";
import { ruleCatalog } from "./rule-catalog.js";
import { showTransaction } from "./transaction.js";

const LAYOUT = `<div class="kpis" id="k"></div>
  <div class="grid g-2-1">
    <div class="card"><div class="card-head"><h2>Activité quotidienne</h2><span class="muted small" id="range"></span></div><div class="chart" id="days"></div></div>
    <div class="card"><div class="card-head"><h2>Décisions</h2></div><div id="decisions"></div></div>
  </div>
  <div class="grid g-2-1 mt">
    <div class="card"><div class="card-head"><h2>Règles métier déclenchées</h2><a href="/app/rules" data-link class="small">Paramétrer</a></div><div id="rulestats"></div></div>
    <div class="card"><div class="card-head"><h2>Flux temps réel</h2><span class="muted small">décisions de la couche speed</span></div>
      <ul class="feed" id="feed"><li class="empty" style="display:block;border:0">En attente de transactions…</li></ul></div>
  </div>
  <div class="grid g2 mt">
    <div class="card"><div class="card-head"><h2>Fraude par type</h2></div><div id="bytype"></div></div>
    <div class="card"><div class="card-head"><h2>Régions les plus touchées</h2></div><div id="byregion"></div></div>
  </div>`;

export async function dashboard(view, ctx) {
  view.innerHTML = LAYOUT;
  // Le catalogue des libellés de règles n'est pas attendu : KPI et graphiques s'affichent d'abord.
  const catalog = ruleCatalog();
  ctx.onScore = addToFeed; // chaque décision temps réel (SSE) s'ajoute au flux
  const byFraud = (rows, name) => hbars(rows, name, (r) => r.fraud_amount, (r) => `${int(r.nb_frauds)} · ${mad(r.fraud_amount)}`);
  // Blocs indépendants : chacun s'affiche dès qu'il est prêt, une erreur n'efface pas les autres.
  await Promise.all([
    block("#k", api("/api/kpi"), (k) => { renderKpis(k); renderCharts(k); }),
    block("#rulestats", api("/api/stats/rules"), (stats) => {
      renderRuleStats(stats, {}); // codes tout de suite, libellés dès que le catalogue arrive
      catalog.then((c) => renderRuleStats(stats, c)).catch(() => {});
    }),
    block("#bytype", api("/api/cube", { query: { level: "type" } }), (rows) => {
      $("#bytype").innerHTML = byFraud(rows.filter((r) => r.nb_frauds), (r) => label(r.type));
    }),
    block("#byregion", api("/api/cube", { query: { level: "region" } }), (rows) => {
      $("#byregion").innerHTML = byFraud(rows.slice(0, 8), (r) => r.region);
    }),
  ]);
}

async function block(selector, request, render) {
  try {
    const data = await request;
    if ($(selector)) render(data); // page quittée entre-temps : rien à afficher
  } catch (err) {
    const el = $(selector);
    if (el) el.innerHTML = `<div class="empty">Données indisponibles (${esc(err.message)})</div>`;
  }
}

function renderKpis({ totals: t, live_24h: live = {} }) {
  const openCases = (t.cases?.NEW || 0) + (t.cases?.IN_PROGRESS || 0);
  const p95 = live.latency_p95_s ?? t.latency_p95_s;
  $("#k").innerHTML = [
    kpi("Transactions analysées", int(t.nb_transactions + (live.nb || 0)), `${int(t.batch_scores)} batch · ${int(t.speed_scores + (live.nb || 0))} temps réel`),
    kpi("Bloquées", int(t.nb_blocked + (live.blocked || 0)), mad(t.blocked_amount + (live.blocked_amount || 0)), "danger"),
    kpi("À vérifier", int(t.nb_review + (live.review || 0)), "règles + score de vigilance", "warn"),
    kpi("Dossiers ouverts", int(openCases), `${int(t.cases?.CONFIRMED_FRAUD || 0)} fraudes confirmées`, openCases ? "warn" : "ok"),
    kpi("Taux de détection (modèle)", pct(t.detection_rate), `${int(t.frauds_detected)} / ${int(t.nb_frauds)} fraudes`),
    kpi("Précision (modèle)", pct(t.precision), `${int(t.false_positives)} faux positifs`),
    kpi("Latence p95 temps réel", p95 != null ? `${Number(p95).toLocaleString("fr-FR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })} s` : "–", "objectif < 5 s", p95 > 5 ? "danger" : "ok"),
  ].join("");
}

function renderCharts({ totals: t, live_24h: live = {}, days }) {
  if (days.length) $("#range").textContent = `${days[0].event_date} → ${days.at(-1).event_date}`;
  $("#days").innerHTML = barChart(
    days.map((d) => ({ label: d.event_date.slice(5), frauds: d.nb_frauds, blocked: d.nb_blocked, review: d.nb_review })),
    [
      { key: "frauds", label: "Fraudes réelles", color: COLORS.grey },
      { key: "blocked", label: "Bloquées", color: COLORS.red },
      { key: "review", label: "À vérifier", color: COLORS.amber },
    ],
  );
  const blocked = t.nb_blocked + (live.blocked || 0);
  const review = t.nb_review + (live.review || 0);
  const approved = t.nb_transactions + (live.nb || 0) - blocked - review;
  $("#decisions").innerHTML = donut([
    { label: "Acceptées", value: approved, color: COLORS.green },
    { label: "À vérifier", value: review, color: COLORS.amber },
    { label: "Bloquées", value: blocked, color: COLORS.red },
  ], "décisions");
}

function renderRuleStats(stats, catalog) {
  const el = $("#rulestats");
  if (!el) return; // page quittée avant l'arrivée du catalogue
  el.innerHTML = stats.length
    ? table([
      { label: "Règle", html: (r) => `<b>${esc(r.code.split("_")[0])}</b> ${esc(catalog[r.code]?.name || r.code)}` },
      { label: "Déclenchements", r: true, html: (r) => int(r.hits) },
      { label: "Vraies fraudes", r: true, html: (r) => `${int(r.true_frauds)} <span class="muted">(${pct(r.true_frauds / Math.max(r.hits, 1))})</span>` },
      { label: "Confirmées / FP", r: true, html: (r) => `${int(r.confirmed)} / ${int(r.false_positives)}` },
    ], stats)
    : `<div class="empty">Aucune règle déclenchée pour l'instant</div>`;
}

function addToFeed(s) {
  const feed = $("#feed");
  if (!feed) return;
  feed.querySelector(".empty")?.remove();
  feed.insertAdjacentHTML("afterbegin", `<li class="fresh">${badge(s.decision)}
    <span><b>${esc(label(s.type))}</b> ${mad(s.amount)}<br><span class="muted small">${dt(s.event_ts)} · ${esc(s.location || "")}</span></span>
    <span>${scoreBar(s.score)}</span></li>`);
  feed.firstElementChild.onclick = () => showTransaction(s.transaction_id);
  while (feed.children.length > 30) feed.lastElementChild.remove();
}
