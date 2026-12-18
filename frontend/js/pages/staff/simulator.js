// Simulateur : injecte une transaction dans Kafka et affiche la décision temps réel (recette des règles).
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { label, mad } from "../../lib/format.js";
import { badge, scoreBar, tabs, toast } from "../../lib/ui.js";
import { showTransaction } from "./transaction.js";

const SCENARIOS = {
  normal: { type: "PAYMENT", amount: 350, name_dest: "M1200345", old_balance_orig: 5000, label: "Paiement marchand courant" },
  big: { type: "TRANSFER", amount: 250000, name_dest: "C5550001", old_balance_orig: 900000, label: "Virement de montant élevé (R03)" },
  drain: { type: "CASH_OUT", amount: 48000, name_dest: "C7770001", old_balance_orig: 48000, label: "Vidage du compte (R06)" },
  limit: { type: "TRANSFER", amount: 2500000, name_dest: "C9990001", old_balance_orig: 3000000, label: "Dépassement de plafond (R01)" },
};

export async function simulator(view, ctx) {
  const ref = await api("/api/reference");
  const opts = (xs, text = (x) => x) => xs.map((x) => `<option value="${esc(x)}">${esc(text(x))}</option>`).join("");
  view.innerHTML = `<div class="grid g2"><div class="card"><h2>Simulateur de transaction</h2>
      <p class="small muted">Injecte une transaction dans Kafka pour tester la chaîne complète (règles + modèle) et le paramétrage des règles.</p>
      <div class="tabs" id="sc">${Object.entries(SCENARIOS).map(([k, s], i) => `<button data-v="${k}" class="${i ? "" : "on"}">${esc(s.label.split(" (")[0])}</button>`).join("")}</div>
      <form id="sim" class="mt">
        <label>Compte émetteur<input name="account_id" value="ACC-0000042" pattern="ACC-\\d{7}" required></label>
        <div class="grid g2"><label>Type<select name="type">${opts(ref.types, label)}</select></label><label>Montant (MAD)<input name="amount" type="number" min="1" step="0.01" required></label></div>
        <div class="grid g2"><label>Bénéficiaire<input name="name_dest" pattern="[CM]\\d+" required></label><label>Solde avant opération<input name="old_balance_orig" type="number" min="0" step="0.01"></label></div>
        <div class="grid g2"><label>Canal<select name="channel">${opts(ref.channels)}</select></label><label>Région<select name="location">${opts(ref.regions)}</select></label></div>
        <button class="btn primary" type="submit">Injecter la transaction</button>
      </form></div>
    <div class="card"><h2>Résultats</h2><ul class="feed" id="res"><li class="empty" style="display:block;border:0">Aucune simulation</li></ul></div></div>`;

  const form = $("#sim");
  const fill = (k) => Object.entries(SCENARIOS[k]).forEach(([f, v]) => { if (form[f]) form[f].value = v; });
  fill("normal");
  tabs($("#sc"), fill);

  const sentAt = new Map(); // transaction_id -> instant d'envoi (mesure du temps de réponse)
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const d = Object.fromEntries(new FormData(form));
    const body = {
      type: d.type, amount: +d.amount, name_dest: d.name_dest, channel: d.channel, location: d.location,
      old_balance_orig: d.old_balance_orig === "" ? null : +d.old_balance_orig,
    };
    try {
      const r = await api("/api/simulate", { method: "POST", body, query: { account_id: d.account_id } });
      $("#res .empty")?.remove();
      $("#res").insertAdjacentHTML("afterbegin", `<li id="s-${r.transaction_id}"><span class="spinner" style="width:18px;height:18px;border-width:2px"></span>
        <span><b>${esc(label(body.type))}</b> ${mad(body.amount)}<br><span class="muted small">en attente de la couche speed…</span></span><span></span></li>`);
      sentAt.set(r.transaction_id, performance.now());
    } catch (err) { toast(err.message); }
  });

  // La décision arrive par le flux temps réel (SSE) : on complète la ligne correspondante.
  ctx.onScore = (s) => {
    const li = document.getElementById(`s-${s.transaction_id}`);
    if (!li) return;
    const secs = ((performance.now() - sentAt.get(s.transaction_id)) / 1000).toFixed(1);
    li.innerHTML = `${badge(s.decision)}<span><b>${esc(label(s.type))}</b> ${mad(s.amount)} · ${esc(s.decision_reason || "")}
      <br><span class="muted small">règles : ${esc(s.rule_hits || "aucune")} · réponse en ${secs} s</span></span><span>${scoreBar(s.score)}</span>`;
    li.classList.add("fresh");
    li.onclick = () => showTransaction(s.transaction_id);
  };
}
