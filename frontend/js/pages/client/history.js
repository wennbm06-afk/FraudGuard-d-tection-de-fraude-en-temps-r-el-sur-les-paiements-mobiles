// Historique personnel du client, filtrable par statut, chargement progressif.
import { api } from "../../lib/api.js";
import { $, $$ } from "../../lib/dom.js";
import { transactionList } from "./transaction-list.js";

export async function history(view) {
  const state = { page: 1, decision: "", items: [] };
  view.innerHTML = `<h2 style="margin-bottom:12px">Mes opérations</h2><div class="tabs" id="f" style="margin-bottom:12px">
    <button data-v="" class="on">Toutes</button><button data-v="APPROVE">Acceptées</button><button data-v="REVIEW">En vérification</button><button data-v="BLOCK">Bloquées</button></div>
    <div class="card"><div id="list"></div><button class="btn block mt" id="more" hidden>Afficher plus</button></div>`;
  const load = async (append = false) => {
    const data = await api("/api/me/transactions", { query: { page: state.page, page_size: 20, decision: state.decision } });
    state.items = append ? [...state.items, ...data.items] : data.items;
    $("#list").innerHTML = transactionList(state.items);
    $("#more").hidden = state.items.length >= data.total;
  };
  $$("#f button").forEach((b) => b.addEventListener("click", () => {
    $$("#f button").forEach((x) => x.classList.toggle("on", x === b));
    state.decision = b.dataset.v; state.page = 1; load();
  }));
  $("#more").onclick = () => { state.page += 1; load(true); };
  await load();
}
