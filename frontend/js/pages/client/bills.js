// Factures du client (base bank) : à payer, en cours de paiement, payées.
// Payer envoie un paiement marchand dans Kafka ; la couche speed décide (acceptée -> facture payée).
import { api } from "../../lib/api.js";
import { $$, esc } from "../../lib/dom.js";
import { mad } from "../../lib/format.js";
import { toast } from "../../lib/ui.js";

const TONE = { UNPAID: "REVIEW", PENDING: "PENDING", PAID: "APPROVE" };
const dateFr = (d) => new Date(`${d}T00:00:00`).toLocaleDateString("fr-FR", { day: "numeric", month: "long", year: "numeric" });

function billCard(b) {
  const late = b.status === "UNPAID" && new Date(`${b.due_date}T23:59:59`) < new Date();
  const action = b.status === "UNPAID"
    ? `<button class="btn primary" data-pay="${esc(b.bill_id)}" data-amount="${b.amount}" data-service="${esc(b.service)}">Payer ${mad(b.amount)}</button>`
    : "";
  const when = b.status === "PAID" ? `Payée le ${new Date(b.paid_at).toLocaleDateString("fr-FR")}` : `Échéance : ${dateFr(b.due_date)}${late ? " · en retard" : ""}`;
  return `<div class="card bill"><div style="display:flex;justify-content:space-between;gap:10px;align-items:flex-start">
      <div><b>${esc(b.service)}</b><div class="small muted">${esc(b.biller)} · réf. ${esc(b.reference)}</div>
        <div class="small ${late ? "" : "muted"}" style="${late ? "color:var(--danger)" : ""}">${when}</div></div>
      <div style="text-align:right"><div class="tx-amount">${mad(b.amount)}</div>
        <span class="badge b-${TONE[b.status]}">${esc(b.status_label)}</span></div></div>
      ${action ? `<div class="mt">${action}</div>` : ""}</div>`;
}

export async function bills(view, ctx) {
  let timer = null;
  const load = async () => {
    const data = await api("/api/me/bills");
    if (!view.isConnected) return;
    const open = data.items.filter((b) => b.status !== "PAID");
    const paid = data.items.filter((b) => b.status === "PAID");
    view.innerHTML = `<h2 style="margin-bottom:6px">Mes factures</h2>
      <p class="muted small" style="margin:0 0 14px">${data.to_pay ? `${data.to_pay} facture(s) à payer · ${mad(data.to_pay_amount)}` : "Aucune facture à payer"}</p>
      <details class="card small"><summary><b>Comment ça marche ?</b></summary>
        <p style="margin:8px 0 0">Vos factures du mois (électricité, eau, internet, téléphone, assurance) arrivent ici automatiquement.
        Quand vous appuyez sur « Payer », le paiement passe par le contrôle anti-fraude :</p>
        <ul style="margin:6px 0 0;padding-left:18px"><li><b>accepté</b> : la facture passe à « Payée » ;</li>
        <li><b>à vérifier</b> : elle reste « Paiement en vérification » jusqu'à la décision de notre équipe ;</li>
        <li><b>refusé</b> : elle est de nouveau à régler.</li></ul></details>
      ${open.length ? open.map(billCard).join("") : `<div class="card empty">Toutes vos factures sont réglées</div>`}
      ${paid.length ? `<h3 class="mt" style="margin-bottom:8px">Payées récemment</h3>${paid.map(billCard).join("")}` : ""}`;
    $$("[data-pay]", view).forEach((btn) => btn.addEventListener("click", async () => {
      if (!confirm(`Payer la facture ${btn.dataset.service} de ${mad(+btn.dataset.amount)} ?`)) return;
      btn.disabled = true;
      btn.textContent = "Envoi…";
      try {
        await api(`/api/me/bills/${encodeURIComponent(btn.dataset.pay)}/pay`, { method: "POST" });
        toast("Paiement envoyé : analyse anti-fraude en cours");
      } catch (err) {
        toast(err.message);
      }
      load().catch(() => {});
    }));
    // Tant qu'un paiement est en cours, on actualise pour afficher la décision.
    clearTimeout(timer);
    if (data.items.some((b) => b.status === "PENDING")) timer = setTimeout(() => load().catch(() => {}), 5000);
  };
  ctx.cleanup = () => clearTimeout(timer);
  await load();
}
