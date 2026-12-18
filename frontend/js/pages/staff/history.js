// Historique des transactions : recherche multicritère, tri, pagination, export CSV.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, label, mad, short } from "../../lib/format.js";
import { badge, bindRows, pager, ruleTags, scoreBar, table } from "../../lib/ui.js";
import { ruleCatalog } from "./rule-catalog.js";
import { showTransaction } from "./transaction.js";

const COLUMNS = [
  { label: "Date", html: (t) => dt(t.event_ts) },
  { label: "Transaction", html: (t) => `<span class="mono">${esc(short(t.transaction_id, 14))}</span>` },
  { label: "Compte (pseudonyme)", html: (t) => `<span class="mono">${esc(short(t.account_key, 10))}</span>` },
  { label: "Type", html: (t) => esc(label(t.type)) },
  { label: "Montant", r: true, html: (t) => mad(t.amount) },
  { label: "Canal", html: (t) => esc(t.channel || "–") },
  { label: "Score", html: (t) => scoreBar(t.score) },
  { label: "Décision", html: (t) => badge(t.decision) },
  { label: "Règles", html: (t) => ruleTags(t.rule_hits) },
  { label: "Dossier", html: (t) => badge(t.case_status) || "–" },
  { label: "Source", html: (t) => badge(t.score_source) },
];
const CSV_KEYS = ["transaction_id", "event_ts", "account_key", "type", "amount", "channel", "location", "score", "decision", "decision_reason", "rule_hits", "case_status", "score_source"];

const options = (items, value, text) => items.map((x) => `<option value="${esc(value(x))}">${esc(text(x))}</option>`).join("");

function filtersForm(ref, catalog) {
  return `<form class="filters" id="f">
    <label>Recherche<input name="q" placeholder="ID transaction ou clé compte"></label>
    <label>Du<input type="date" name="date_from"></label><label>Au<input type="date" name="date_to"></label>
    <label>Type<select name="type"><option value="">Tous</option>${options(ref.types, (t) => t, label)}</select></label>
    <label>Décision<select name="decision"><option value="">Toutes</option><option value="APPROVE">Acceptée</option><option value="REVIEW">À vérifier</option><option value="BLOCK">Bloquée</option></select></label>
    <label>Source<select name="source"><option value="">Toutes</option><option value="speed">Temps réel</option><option value="batch">Batch</option></select></label>
    <label>Règle<select name="rule"><option value="">Toutes</option>${options(Object.values(catalog), (r) => r.code, (r) => `${r.code.split("_")[0]} ${r.name}`)}</select></label>
    <label>Score min.<input type="number" name="min_score" min="0" max="1" step="0.05"></label>
    <label>Montant min.<input type="number" name="min_amount" min="0" step="100"></label>
    <label>Tri<select name="sort"><option value="date">Plus récentes</option><option value="score">Score décroissant</option><option value="amount">Montant décroissant</option></select></label>
    <div class="actions"><button class="btn primary" type="submit">Filtrer</button><button class="btn" type="reset">Effacer</button>
      <button class="btn" type="button" id="csv" title="Exporter la page en CSV">CSV</button></div>
  </form>`;
}

function downloadCsv(items) {
  const cell = (v) => `"${String(v ?? "").replace(/"/g, '""')}"`;
  const csv = [CSV_KEYS.join(";"), ...items.map((r) => CSV_KEYS.map((k) => cell(r[k])).join(";"))].join("\n");
  const blob = new Blob(["﻿" + csv], { type: "text/csv" }); // BOM : accents lisibles dans Excel
  Object.assign(document.createElement("a"), { href: URL.createObjectURL(blob), download: "fraudguard_transactions.csv" }).click();
}

export async function history(view) {
  const [ref, catalog] = await Promise.all([api("/api/reference"), ruleCatalog()]);
  const state = { page: 1, items: [] };
  view.innerHTML = `<div class="card">${filtersForm(ref, catalog)}<div id="list"></div></div>`;

  const load = async () => {
    const filters = Object.fromEntries(new FormData($("#f")));
    const data = await api("/api/transactions", { query: { ...filters, page: state.page, page_size: 25 } });
    state.items = data.items;
    $("#list").innerHTML = table(COLUMNS, data.items, { onRow: true })
      + pager(data.total, state.page, 25, (p) => { state.page = p; load(); });
    bindRows($("#list"), data.items, (t) => showTransaction(t.transaction_id, load));
  };
  $("#f").addEventListener("submit", (e) => { e.preventDefault(); state.page = 1; load(); });
  $("#f").addEventListener("reset", () => setTimeout(() => { state.page = 1; load(); }));
  $("#csv").onclick = () => downloadCsv(state.items);
  await load();
}
