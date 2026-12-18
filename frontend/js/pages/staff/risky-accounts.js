// Comptes à risque : classement par score de risque 0-100 sur 30 jours.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int, mad, short } from "../../lib/format.js";
import { bindRows, scoreBar, table } from "../../lib/ui.js";
import { riskBadge, showAccount } from "./account.js";

export const RISK_COLUMNS = [
  { label: "Risque", html: (a) => riskBadge(a.risk_score, a.risk_level) },
  { label: "Compte (pseudonyme)", html: (a) => `<span class="mono">${esc(short(a.account_key, 16))}</span>` },
  { label: "Opérations", r: true, html: (a) => int(a.nb_tx) },
  { label: "Volume", r: true, html: (a) => mad(a.volume) },
  { label: "Score max", html: (a) => scoreBar(a.max_score) },
  { label: "Bloquées", r: true, html: (a) => int(a.blocked) },
  { label: "À vérifier", r: true, html: (a) => int(a.review) },
  { label: "Fraudes confirmées", r: true, html: (a) => int(a.confirmed) },
  { label: "Dernière opération", html: (a) => dt(a.last_tx) },
];

export async function riskyAccounts(view) {
  view.innerHTML = `<div class="card"><div class="card-head"><div><h2>Comptes à risque</h2>
      <p class="small muted" style="margin:4px 0 0">Score 0-100 sur 30 jours : 35 × score max du modèle + 25 si bloqué
      + 15 si en vérification + 25 si fraude confirmée.</p></div>
      <select id="min" style="width:auto"><option value="60">Risque élevé (≥ 60)</option><option value="30" selected>Risque moyen et plus (≥ 30)</option><option value="0">Tous</option></select>
    </div><div id="list"></div></div>`;
  const load = async () => {
    const items = await api("/api/accounts/risk", { query: { min_score: $("#min").value, limit: 100 } });
    $("#list").innerHTML = table(RISK_COLUMNS, items, { onRow: true, empty: "Aucun compte au-dessus du seuil" });
    bindRows($("#list"), items, (a) => showAccount(a.account_key));
  };
  $("#min").onchange = load;
  await load();
}
