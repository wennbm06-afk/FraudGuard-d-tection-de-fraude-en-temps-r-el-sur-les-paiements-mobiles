// Analyse OLAP : coupes du cube gold.fraud_cube (type, heure, segment, région).
import { api } from "../../lib/api.js";
import { COLORS, barChart, hbars } from "../../lib/charts.js";
import { $, esc } from "../../lib/dom.js";
import { int, label, mad, pct } from "../../lib/format.js";
import { table } from "../../lib/ui.js";

const LEVELS = {
  type: { text: "Par type", dims: ["type"] },
  hour: { text: "Type × heure", dims: ["type", "hour_of_day"] },
  segment: { text: "Par segment client", dims: ["segment"] },
  region: { text: "Par région", dims: ["region"] },
  segment_region: { text: "Segment × région", dims: ["segment", "region"] },
};

export async function analysis(view) {
  const ref = await api("/api/reference");
  view.innerHTML = `<div class="card"><div class="card-head"><h2>Cube OLAP (gold.fraud_cube)</h2>
      <div style="display:flex;gap:8px;flex-wrap:wrap">
        <select id="lvl" style="width:auto">${Object.entries(LEVELS).map(([k, l]) => `<option value="${k}">${l.text}</option>`).join("")}</select>
        <select id="tp" style="width:auto"><option value="">Tous types</option>${ref.types.map((t) => `<option value="${t}">${label(t)}</option>`).join("")}</select>
      </div></div>
    <div class="chart" id="ch"></div><div id="tb" class="mt"></div>
    <p class="muted small">Agrégats calculés par <code>GROUP BY CUBE(type, heure, segment, région)</code> dans la couche batch ;
    <code>grouping_id</code> sélectionne le niveau.</p></div>`;

  const load = async () => {
    const level = $("#lvl").value;
    const data = await api("/api/cube", { query: { level, type: $("#tp").value } });
    const { dims } = LEVELS[level];
    $("#ch").innerHTML = level === "hour" ? hourChart(data)
      : hbars(data.slice(0, 12), (r) => dims.map((d) => label(r[d])).join(" · "), (r) => r.fraud_amount, (r) => `${int(r.nb_frauds)} fraudes · ${mad(r.fraud_amount)}`);
    $("#tb").innerHTML = table([
      ...dims.map((d) => ({ label: d.replace("_of_day", ""), html: (r) => esc(label(r[d])) })),
      { label: "Transactions", r: true, html: (r) => int(r.nb_transactions) },
      { label: "Fraudes", r: true, html: (r) => int(r.nb_frauds) },
      { label: "Montant total", r: true, html: (r) => mad(r.total_amount) },
      { label: "Montant frauduleux", r: true, html: (r) => mad(r.fraud_amount) },
      { label: "Taux", r: true, html: (r) => pct(r.fraud_rate) },
    ], data, { empty: "Cube non disponible : lancer la couche batch puis gold.serving" });
  };
  $("#lvl").onchange = load;
  $("#tp").onchange = load;
  await load();
}

/** Fraudes par heure de la journée (somme sur les types). */
function hourChart(data) {
  const byHour = Array.from({ length: 24 }, (_, h) => ({ label: `${h}h`, frauds: 0 }));
  data.forEach((r) => { byHour[r.hour_of_day].frauds += r.nb_frauds; });
  return barChart(byHour, [{ key: "frauds", label: "Fraudes", color: COLORS.red }]);
}
