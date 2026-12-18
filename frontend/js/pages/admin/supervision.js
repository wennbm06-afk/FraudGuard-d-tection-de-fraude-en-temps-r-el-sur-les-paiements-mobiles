// Supervision : état des composants de la plateforme, rafraîchi toutes les 10 s.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int } from "../../lib/format.js";
import { badge, table } from "../../lib/ui.js";

const STATUS = {
  ok: ["APPROVE", "Opérationnel"],
  warn: ["REVIEW", "Dégradé"],
  down: ["BLOCK", "Hors ligne"],
};
const num = (v) => (typeof v === "number" ? (Number.isInteger(v) ? int(v) : v.toFixed(2)) : esc(v));

function componentCard(c) {
  const metrics = Object.entries(c.metrics || {})
    .map(([k, v]) => `<div class="small"><span class="muted">${esc(k)}</span> <b class="num">${num(v)}</b></div>`).join("");
  return `<div class="card" style="margin:0">
    <div class="card-head" style="margin-bottom:6px"><b>${esc(c.name)}</b>${badge(...STATUS[c.status])}</div>
    ${c.ms != null ? `<div class="small muted">temps de réponse ${c.ms} ms</div>` : ""}
    ${c.detail ? `<div class="small muted">${esc(c.detail)}</div>` : ""}${metrics}
    ${c.api_consumer_lag != null ? `<div class="small"><span class="muted">retard du consommateur API</span> <b>${int(c.api_consumer_lag)}</b></div>` : ""}
  </div>`;
}

export async function supervision(view, ctx) {
  view.innerHTML = `<div class="card" style="margin-bottom:16px"><div class="card-head"><h2>Supervision de la plateforme</h2><span class="muted small" id="upd"></span></div>
      <div class="grid g3" id="comps"></div></div>
    <div class="grid g2"><div class="card"><h2>Fraîcheur des données</h2><dl class="facts mt" id="fresh"></dl></div>
      <div class="card"><h2>Kafka</h2><div id="topics" class="mt"></div></div></div>
    <p class="small muted">Métriques détaillées et historiques : Grafana (profil <code>viz</code>, http://127.0.0.1:3000) alimenté par Prometheus.</p>`;

  const load = async () => {
    const s = await api("/api/system");
    $("#comps").innerHTML = s.components.map(componentCard).join("");
    const f = s.freshness || {};
    $("#fresh").innerHTML = `<div><dt>Dernier score temps réel</dt><dd>${dt(f.last_live_score)}</dd></div>
      <div><dt>Scores temps réel stockés</dt><dd>${int(f.live_scores)}</dd></div>
      <div><dt>Dernier score batch</dt><dd>${dt(f.last_batch_score)}</dd></div>
      <div><dt>Dernier jour de KPI</dt><dd>${esc(f.last_kpi_day || "–")}</dd></div>`;
    const kafka = s.components.find((c) => c.name === "Kafka");
    $("#topics").innerHTML = kafka?.topics
      ? table([{ label: "Topic", key: "t" }, { label: "Partitions", r: true, key: "p" }, { label: "Messages", r: true, html: (r) => int(r.m) }],
        Object.entries(kafka.topics).map(([t, v]) => ({ t, p: v.partitions ?? "–", m: v.messages })))
      : `<div class="empty">Kafka indisponible</div>`;
    $("#upd").textContent = `actualisé à ${new Date().toLocaleTimeString("fr-FR")}`;
  };
  await load();
  const timer = setInterval(() => load().catch(() => {}), 10000);
  ctx.cleanup = () => clearInterval(timer); // arrêté quand on quitte la page
}
