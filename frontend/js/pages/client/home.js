// Accueil client : plafond journalier restant, raccourcis, dernières opérations.
import { api } from "../../lib/api.js";
import { $$, esc } from "../../lib/dom.js";
import { int, mad } from "../../lib/format.js";
import { icon } from "../../lib/icons.js";
import { badge } from "../../lib/ui.js";
import { bindConfirmButtons, confirmButtons } from "../../security.js";
import { maskAccount, transactionList } from "./transaction-list.js";

export async function home(view, ctx) {
  const [acc, tx, notifs, bills] = await Promise.all([
    api("/api/me/account"), api("/api/me/transactions", { query: { page_size: 5 } }), api("/api/me/notifications"),
    api("/api/me/bills").catch(() => null),
  ]);
  const billsCard = bills?.to_pay
    ? `<div class="card" data-go="bills" style="cursor:pointer;border-color:var(--accent)"><b>${bills.to_pay} facture(s) à payer</b>
        <div class="small muted">Total ${mad(bills.to_pay_amount)} · appuyez pour régler</div></div>`
    : "";
  // Opérations retenues ou bloquées en attente de « Est-ce bien vous ? » : affichées en tête
  const pendingCards = notifs.items.filter((n) => n.pending).map((n) => `<div class="card confirm-card"><b>${esc(n.title)}</b>
    <div class="small">${esc(n.body)}</div>${confirmButtons(n.transaction_id)}</div>`).join("");
  const used = acc.daily_limit ? Math.min(1, acc.today.spent / acc.daily_limit) : 0;
  const blockedWarning = acc.today.blocked
    ? `<div class="card" style="border-color:var(--danger)"><b>${int(acc.today.blocked)} opération(s) bloquée(s) aujourd'hui.</b>
        <p class="small muted" style="margin:4px 0 0">Si vous n'êtes pas à l'origine de ces opérations, contactez votre conseiller.</p></div>`
    : "";
  view.innerHTML = `<p class="muted" style="margin:0 0 10px">Bonjour,</p><h2 style="font-size:1.3rem;margin-bottom:14px">${esc(acc.full_name)}</h2>${pendingCards}
    <div class="account-card">
      <div style="display:flex;justify-content:space-between;align-items:center"><span class="acc">${esc(maskAccount(acc.account_id))}</span>${badge(acc.status || "ACTIVE")}</div>
      <div class="small" style="opacity:.8;margin-top:14px">Plafond restant aujourd'hui</div><div class="big">${mad(acc.remaining ?? null)}</div>
      <div class="small" style="opacity:.8">sur ${mad(acc.daily_limit ?? null)} · ${int(acc.today.nb)} opération(s) aujourd'hui</div>
      <div class="progress"><b style="width:${Math.round(used * 100)}%"></b></div>
    </div>
    <div class="quick"><button data-go="pay" data-type="PAYMENT">${icon("pay")}Payer</button>
      <button data-go="pay" data-type="TRANSFER">${icon("transfer")}Envoyer</button>
      <button data-go="bills">${icon("bill")}Factures</button></div>${billsCard}
    <div class="card"><div class="card-head"><h2>Dernières opérations</h2><a href="/app/history" data-link class="small">Tout voir</a></div>${transactionList(tx.items)}</div>
    ${blockedWarning}`;
  $$("[data-go]", view).forEach((b) => b.addEventListener("click", () => ctx.go(b.dataset.go, { type: b.dataset.type })));
  bindConfirmButtons(view, () => { home(view, ctx); ctx.refreshBell?.(); });
}
