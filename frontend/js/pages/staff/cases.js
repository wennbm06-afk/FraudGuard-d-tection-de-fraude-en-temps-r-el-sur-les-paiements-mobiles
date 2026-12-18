// Dossiers d'enquête : file de travail (à traiter, mes dossiers, clôturés), filtrée par priorité.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, label, mad } from "../../lib/format.js";
import { badge, bindRows, pager, ruleTags, scoreBar, table, tabs } from "../../lib/ui.js";
import { showTransaction } from "./transaction.js";

const COLUMNS = [
  { label: "Priorité", html: (c) => badge(c.priority) },
  { label: "Date", html: (c) => dt(c.event_ts) },
  { label: "Type", html: (c) => esc(label(c.type)) },
  { label: "Montant", r: true, html: (c) => mad(c.amount) },
  { label: "Score", html: (c) => scoreBar(c.score) },
  { label: "Décision", html: (c) => badge(c.decision) },
  { label: "Règles", html: (c) => ruleTags(c.rule_hits) },
  { label: "Statut", html: (c) => badge(c.status) },
  { label: "Affecté à", html: (c) => esc(c.assignee || "—") },
  { label: "Source", html: (c) => badge(c.score_source) },
];

export async function cases(view) {
  const state = { status: "open", priority: "", page: 1 };
  view.innerHTML = `<div class="card"><div class="card-head">
      <div class="tabs" id="st"><button data-v="open" class="on">À traiter</button><button data-v="mine">Mes dossiers</button>
        <button data-v="closed">Clôturés</button><button data-v="all">Tous</button></div>
      <select id="prio" style="width:auto"><option value="">Toutes priorités</option><option value="HIGH">Haute</option><option value="MEDIUM">Moyenne</option><option value="LOW">Basse</option></select>
    </div><div id="list"></div></div>`;

  const load = async () => {
    const data = await api("/api/cases", { query: { status: state.status, priority: state.priority, page: state.page } });
    $("#list").innerHTML = table(COLUMNS, data.items, { onRow: true, empty: "Aucun dossier" })
      + pager(data.total, state.page, 25, (p) => { state.page = p; load(); });
    bindRows($("#list"), data.items, (c) => showTransaction(c.transaction_id, load));
  };
  tabs($("#st"), (v) => { state.status = v; state.page = 1; load(); });
  $("#prio").onchange = (e) => { state.priority = e.target.value; state.page = 1; load(); };
  await load();
}
