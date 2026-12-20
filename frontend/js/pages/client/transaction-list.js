// Liste d'opérations du client, regroupées par jour (statut affiché, jamais le score).
import { esc } from "../../lib/dom.js";
import { day, label, mad, time } from "../../lib/format.js";
import { icon } from "../../lib/icons.js";
import { badge } from "../../lib/ui.js";

const TYPE_ICON = { PAYMENT: "pay", TRANSFER: "transfer", CASH_OUT: "transfer", CASH_IN: "transfer", DEBIT: "pay" };

export function transactionList(items) {
  if (!items.length) return `<div class="empty">Aucune opération</div>`;
  let out = "", lastDay = "";
  items.forEach((t) => {
    const d = day(t.event_ts);
    if (d !== lastDay) { out += `<div class="day-sep">${esc(d)}</div>`; lastDay = d; }
    out += `<li><span class="tx-ico">${icon(TYPE_ICON[t.type] || "pay")}</span>
      <span><b>${esc(label(t.type))}</b><br><span class="muted small">${time(t.event_ts)} · ${esc(t.channel || "")}</span></span>
      <span><div class="tx-amount">${t.type === "CASH_IN" ? "+" : "−"}${mad(t.amount)}</div><div style="text-align:right">${t.decision ? badge(t.decision, t.status_label) : `<span class="badge b-PENDING">${esc(t.status_label || "En cours d'analyse")}</span>`}</div></span></li>`;
  });
  return `<ul class="tx-list">${out}</ul>`;
}

/** Numéro de compte masqué : ACC-0000042 -> ACC-•••0042. */
export const maskAccount = (acc) => (acc ? acc.replace(/(\d{3})(\d{4})$/, "•••$2") : "");
