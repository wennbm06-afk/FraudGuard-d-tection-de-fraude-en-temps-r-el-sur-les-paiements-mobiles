// Graphiques en SVG natif (sans bibliothèque) : histogramme, anneau, barres horizontales.
import { esc } from "./dom.js";
import { int, pct } from "./format.js";

export const COLORS = { blue: "#5b8def", red: "#dc2626", amber: "#d97706", green: "#16a34a", grey: "#94a3b8" };

const EMPTY = `<div class="empty">Pas encore de données</div>`;

/** Histogramme groupé : rows = [{ label, <clé de série>: valeur }], series = [{ key, label, color }]. */
export function barChart(rows, series, { height = 210 } = {}) {
  if (!rows.length) return EMPTY;
  const W = 720, H = height, L = 36, B = 22, T = 10;
  const max = Math.max(1, ...rows.flatMap((r) => series.map((s) => r[s.key] || 0)));
  const gw = (W - L - 6) / rows.length, bw = (gw * 0.8) / series.length;
  const step = Math.ceil(rows.length / 14);
  let svg = "";
  [0, 0.5, 1].forEach((f) => {
    const y = T + (H - T - B) * (1 - f);
    svg += `<line x1="${L}" x2="${W}" y1="${y}" y2="${y}" stroke="var(--border)"/><text x="${L - 6}" y="${y + 3}" text-anchor="end">${int(Math.round(max * f))}</text>`;
  });
  rows.forEach((r, i) => {
    series.forEach((s, j) => {
      const h = ((H - T - B) * (r[s.key] || 0)) / max;
      svg += `<rect x="${L + i * gw + gw * 0.1 + j * bw}" y="${H - B - h}" width="${Math.max(bw - 1, 1)}" height="${h}" rx="2" fill="${s.color}"><title>${esc(r.label)} · ${esc(s.label)} : ${int(r[s.key] || 0)}</title></rect>`;
    });
    if (i % step === 0) svg += `<text x="${L + i * gw + gw / 2}" y="${H - 6}" text-anchor="middle">${esc(r.label)}</text>`;
  });
  const legend = series.map((s) => `<span><i style="background:${s.color}"></i>${esc(s.label)}</span>`).join("");
  return `<div class="legend">${legend}</div><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Histogramme">${svg}</svg>`;
}

/** Anneau de répartition : parts = [{ label, value, color }]. */
export function donut(parts, centerLabel) {
  const total = parts.reduce((a, p) => a + (p.value || 0), 0);
  if (!total) return EMPTY;
  let acc = 0;
  const R = 52, C = 2 * Math.PI * R;
  const arcs = parts.map((p) => {
    const len = (C * (p.value || 0)) / total;
    const el = `<circle r="${R}" cx="70" cy="70" fill="none" stroke="${p.color}" stroke-width="18" stroke-dasharray="${len} ${C - len}" stroke-dashoffset="${-acc}" transform="rotate(-90 70 70)"><title>${esc(p.label)} : ${int(p.value)}</title></circle>`;
    acc += len;
    return el;
  }).join("");
  const legend = parts.map((p) => `<div><i style="background:${p.color}"></i>${esc(p.label)} <b class="num">${int(p.value)}</b> <span class="muted">(${pct((p.value || 0) / total)})</span></div>`).join("");
  return `<div style="display:flex;gap:18px;align-items:center;flex-wrap:wrap"><svg viewBox="0 0 140 140" width="140" height="140">${arcs}
    <text x="70" y="66" text-anchor="middle" style="font-size:18px;font-weight:700;fill:var(--text)">${int(total)}</text>
    <text x="70" y="84" text-anchor="middle">${esc(centerLabel)}</text></svg><div class="legend" style="display:grid;gap:6px">${legend}</div></div>`;
}

/** Barres horizontales classées (palmarès). */
export function hbars(items, labelOf, valueOf, subOf) {
  if (!items.length) return EMPTY;
  const max = Math.max(1, ...items.map(valueOf));
  return items.map((it) => `<div class="hbar"><span>${esc(labelOf(it))}</span><div class="track"><div class="fill" style="width:${(100 * valueOf(it)) / max}%"></div></div><span class="muted num">${subOf(it)}</span></div>`).join("");
}
