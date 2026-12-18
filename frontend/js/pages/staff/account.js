// Profil de risque d'un compte (panneau latéral) : score 0-100, listes, dernières opérations.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int, label, mad } from "../../lib/format.js";
import { badge, bindDrawerClose, drawerHead, kpi, openDrawer, ruleTags, scoreBar, table } from "../../lib/ui.js";
import { addToList } from "./watchlists.js";

export const riskBadge = (score, level) => `<span class="badge b-${level}">${Number(score).toFixed(0)} / 100</span>`;

export async function showAccount(key) {
  const p = await api(`/api/accounts/${key}`);
  const lists = p.watchlists.length
    ? p.watchlists.map((w) => `<div>${w.list_type === "BLACK" ? badge("BLOCK", "Liste noire") : badge("APPROVE", "Liste blanche")}
        ${esc(w.reason)} <span class="muted small">(${esc(w.created_by)}, ${dt(w.created_at)})</span></div>`).join("")
    : `<p class="muted small" style="margin:0">Absent des listes.</p>`;
  openDrawer(`${drawerHead("Profil de risque du compte", esc(key), riskBadge(p.risk_score || 0, p.risk_level))}
    <div class="drawer-content">
      <div class="kpis" style="margin:0">${[
        kpi("Opérations (30 j)", int(p.nb_tx || 0)), kpi("Volume", mad(p.volume || 0)),
        kpi("Bloquées", int(p.blocked || 0), "", "danger"),
        kpi("Fraudes confirmées", int(p.confirmed || 0), "", p.confirmed ? "danger" : "ok"),
      ].join("")}</div>
      <div class="card"><h3>Listes</h3>${lists}<button class="btn danger sm mt" data-black>Ajouter le compte à la liste noire</button></div>
      <div class="card"><h3>Dernières opérations</h3>${table([
        { label: "Date", html: (t) => dt(t.event_ts) }, { label: "Type", html: (t) => esc(label(t.type)) },
        { label: "Montant", r: true, html: (t) => mad(t.amount) }, { label: "Score", html: (t) => scoreBar(t.score) },
        { label: "Décision", html: (t) => badge(t.decision) }, { label: "Règles", html: (t) => ruleTags(t.rule_hits) },
      ], p.transactions)}</div>
    </div>`);
  bindDrawerClose();
  $("[data-black]").onclick = () => addToList({ list_type: "BLACK", entity_type: "ACCOUNT", key }, () => showAccount(key));
}
