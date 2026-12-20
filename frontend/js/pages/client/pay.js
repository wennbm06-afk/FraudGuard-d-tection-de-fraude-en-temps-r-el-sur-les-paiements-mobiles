// Paiement / envoi d'argent : saisie, puis suivi en direct de la décision anti-fraude.
// Le paiement part dans Kafka ; l'écran interroge l'API jusqu'à ce que la couche speed ait décidé.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { label, mad } from "../../lib/format.js";
import { toast } from "../../lib/ui.js";

const POLL_MS = 2000; // intervalle d'interrogation de la décision
const WAIT_ON_SCREEN_MS = 12000; // au-delà, l'écran rend la main (le suivi continue en arrière-plan)
const WATCH_MAX_MS = 15 * 60 * 1000; // durée maximale du suivi en arrière-plan
const MESSAGES = {
  APPROVE: "Votre opération a été exécutée.",
  REVIEW: "Par sécurité, notre équipe vérifie cette opération. Vous serez notifié de la décision.",
  BLOCK: "Cette opération présente un risque élevé et a été bloquée. Contactez votre conseiller si vous en êtes l'auteur.",
};
const TOASTS = { APPROVE: "Opération acceptée", REVIEW: "Opération en cours de vérification", BLOCK: "Opération refusée" };

// Suivi des paiements indépendant de l'écran : changer de page n'interrompt pas l'attente de la décision.
const watchers = new Map(); // transaction_id -> { listeners:Set, decision }

function watchPayment(id, ctx) {
  if (watchers.has(id)) return watchers.get(id);
  const w = { listeners: new Set(), decision: null };
  watchers.set(id, w);
  (async () => {
    const t0 = Date.now();
    while (Date.now() - t0 < WATCH_MAX_MS) {
      await new Promise((r) => setTimeout(r, POLL_MS));
      if (!ctx.user) break; // déconnexion
      try {
        w.decision = await api(`/api/me/payments/${id}`);
        w.listeners.forEach((fn) => fn(w.decision));
        if (!w.listeners.size) toast(`${TOASTS[w.decision.decision]} · réf. ${id.slice(0, 8).toUpperCase()}`);
        if ("vibrate" in navigator) navigator.vibrate(w.decision.decision === "APPROVE" ? 60 : [100, 60, 100]);
        ctx.refreshBell?.();
        break;
      } catch (err) {
        if (err.status && err.status !== 404) break;
      }
    }
    watchers.delete(id);
  })();
  return w;
}

export async function pay(view, ctx) {
  const ref = await api("/api/reference");
  const preset = ctx.params?.type || "PAYMENT";
  view.innerHTML = `<h2 style="margin-bottom:12px">Nouvelle opération</h2><div class="card" id="pay-card"><form id="pay">
    <label>Type d'opération<select name="type"><option value="PAYMENT">Paiement marchand</option><option value="TRANSFER">Envoi d'argent</option><option value="CASH_OUT">Retrait chez un agent</option><option value="CASH_IN">Dépôt chez un agent</option><option value="DEBIT">Prélèvement</option></select></label>
    <label>Bénéficiaire<input name="name_dest" placeholder="M1234567 (marchand) ou C1234567 (particulier)" pattern="[CM]\\d+" required></label>
    <label>Montant (MAD)<input name="amount" type="number" min="1" step="0.01" inputmode="decimal" required></label>
    <label>Solde disponible avant l'opération (MAD)<input name="old_balance_orig" type="number" min="0" step="0.01" inputmode="decimal"></label>
    <div class="grid g2"><label>Canal<select name="channel">${ref.channels.map((c) => `<option ${c === "app" ? "selected" : ""}>${c}</option>`).join("")}</select></label>
    <label>Ville / région<select name="location">${ref.regions.map((r) => `<option>${esc(r)}</option>`).join("")}</select></label></div>
    <label>Motif (optionnel)<input name="note" maxlength="120"></label>
    <button class="btn primary block" type="submit">Valider l'opération</button></form></div><div id="pay-result"></div>`;
  const form = $("#pay");
  form.type.value = preset;
  form.name_dest.value = preset === "PAYMENT" ? "M1200345" : "C";
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const d = Object.fromEntries(new FormData(form));
    const body = { type: d.type, amount: +d.amount, name_dest: d.name_dest, channel: d.channel, location: d.location, old_balance_orig: d.old_balance_orig === "" ? null : +d.old_balance_orig, note: d.note || null };
    const card = $("#pay-card");
    card.hidden = true;
    const out = $("#pay-result");
    const steps = ["Opération transmise", "Contrôles de sécurité", "Analyse anti-fraude", "Décision"];
    const render = (state, n, extra = "") => {
      const titles = { PENDING: "Vérification en cours…", QUEUED: "Analyse en cours", APPROVE: "Opération acceptée", REVIEW: "Opération en cours de vérification", BLOCK: "Opération refusée" };
      const icons = { PENDING: `<div class="spinner"></div>`, QUEUED: "⏳", APPROVE: "✓", REVIEW: "!", BLOCK: "✕" };
      out.innerHTML = `<div class="result ${state}"><div class="big-ico">${icons[state]}</div><h2>${titles[state]}</h2><div class="big" style="font-size:1.6rem;font-weight:700;margin:8px 0">${mad(body.amount)}</div>
        <div class="muted small">${esc(label(body.type))} vers ${esc(body.name_dest)}</div>${extra}
        <div class="steps">${steps.map((s, i) => `<div class="${i < n ? "done" : ""}">${i < n ? "✓" : "○"} ${s}</div>`).join("")}</div></div>
        ${state === "PENDING" ? "" : `<div class="grid g2 mt"><button class="btn" data-new>Nouvelle opération</button><button class="btn primary" data-hist>Mon historique</button></div>`}`;
      $("[data-new]", out)?.addEventListener("click", () => ctx.go("pay"));
      $("[data-hist]", out)?.addEventListener("click", () => ctx.go("history"));
    };
    render("PENDING", 1);
    const t0 = performance.now();
    let transaction_id;
    try {
      ({ transaction_id } = await api("/api/me/payments", { method: "POST", body }));
    } catch (err) {
      toast(err.message);
      card.hidden = false;
      out.innerHTML = "";
      return;
    }
    const txRef = esc(transaction_id.slice(0, 8).toUpperCase());
    render("PENDING", 2);
    const stepTimer = setTimeout(() => render("PENDING", 3), 1500);
    // L'écran attend la décision quelques secondes, puis rend la main sans interrompre le suivi.
    const giveUp = setTimeout(() => render("QUEUED", 3, `<p class="small" style="margin:12px 0 0">Votre opération est enregistrée et en cours d'analyse.
      Vous pouvez quitter cet écran : vous serez averti dès que la décision sera prise.</p><p class="muted small" style="margin:4px 0 0">Réf. ${txRef}</p>`), WAIT_ON_SCREEN_MS);
    const onDecision = (s) => {
      clearTimeout(stepTimer);
      clearTimeout(giveUp);
      const secs = ((performance.now() - t0) / 1000).toFixed(1);
      render(s.decision, 4, `<p class="small" style="margin:12px 0 0">${MESSAGES[s.decision]}</p><p class="muted small" style="margin:4px 0 0">Réf. ${txRef} · réponse en ${secs} s</p>`);
    };
    const w = watchPayment(transaction_id, ctx);
    w.listeners.add(onDecision);
    // En quittant l'écran, on se désabonne : le suivi continue et préviendra par une notification.
    ctx.cleanup = () => {
      clearTimeout(stepTimer);
      clearTimeout(giveUp);
      w.listeners.delete(onDecision);
    };
  });
}
