// Journal d'audit (administrateur) : qui a fait quoi, quand, depuis quelle adresse.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt } from "../../lib/format.js";
import { badge, pager, table } from "../../lib/ui.js";

export async function audit(view) {
  const state = { page: 1, username: "", action: "" };
  view.innerHTML = `<div class="card"><div class="card-head"><h2>Journal d'audit</h2><div style="display:flex;gap:8px;flex-wrap:wrap">
    <input id="u" placeholder="Utilisateur" style="width:160px"><select id="a" style="width:auto"><option value="">Toutes les actions</option></select></div></div><div id="list"></div>
    <p class="small muted">Connexions (réussies et échouées), décisions sur les dossiers, paramétrage des règles, gestion des comptes, paiements et simulations.</p></div>`;
  const load = async () => {
    const data = await api("/api/admin/audit", { query: { page: state.page, username: state.username, action: state.action } });
    const sel = $("#a");
    if (sel.options.length === 1) data.actions.forEach((a) => sel.insertAdjacentHTML("beforeend", `<option>${esc(a)}</option>`));
    $("#list").innerHTML = table([
      { label: "Date", html: (r) => dt(r.ts) }, { label: "Utilisateur", html: (r) => esc(r.username || "anonyme") },
      { label: "Rôle", html: (r) => badge(r.role) || "–" }, { label: "Action", html: (r) => `<b>${esc(r.action)}</b>` },
      { label: "Cible", html: (r) => `<span class="mono">${esc(r.target || "–")}</span>` },
      { label: "Détails", html: (r) => `<span class="small muted" style="white-space:normal">${esc(r.details && Object.keys(r.details).length ? JSON.stringify(r.details) : "")}</span>` },
      { label: "IP", key: "ip" },
    ], data.items) + pager(data.total, state.page, 50, (p) => { state.page = p; load(); });
  };
  let timer;
  $("#u").oninput = (e) => { clearTimeout(timer); timer = setTimeout(() => { state.username = e.target.value.trim(); state.page = 1; load(); }, 350); };
  $("#a").onchange = (e) => { state.action = e.target.value; state.page = 1; load(); };
  await load();
}
