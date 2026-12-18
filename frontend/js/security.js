// Sécurité du compte, commune aux espaces client et équipe risque :
// - passkeys : liste, ajout sur cet appareil, suppression ;
// - notifications push (client) : activation sur cet appareil, test ;
// - « Est-ce bien vous ? » : réponse du client à une opération retenue ou bloquée.
import { api } from "./lib/api.js";
import { esc } from "./lib/dom.js";
import { dt } from "./lib/format.js";
import { disablePush, enablePush, pushState } from "./lib/push.js";
import { toast } from "./lib/ui.js";
import { createPasskey, deviceName, passkeyError, passkeySupported, usePasskey } from "./lib/webauthn.js";

// ------------------------------------------------------------------ passkeys
/** Affiche la gestion des passkeys dans `el` (rechargée après chaque action). */
export async function passkeySection(el) {
  const list = await api("/api/auth/passkeys");
  const supported = passkeySupported();
  el.innerHTML = `<h3>Passkeys (empreinte, Face ID, Windows Hello)</h3>
    <p class="small muted" style="margin-top:0">Connexion sans mot de passe et validation de vos opérations par biométrie.
      Votre empreinte ne quitte jamais l'appareil : seule une signature est envoyée.</p>
    ${list.length ? `<div class="passkeys">${list.map((p) => `<div class="passkey-row"><div><b>${esc(p.device || "Appareil")}</b>
      <div class="small muted">Ajoutée le ${dt(p.created_at)}${p.last_used ? ` · utilisée le ${dt(p.last_used)}` : ""}</div></div>
      <button class="btn sm" type="button" data-del="${p.id}">Supprimer</button></div>`).join("")}</div>`
    : `<p class="small">Aucune passkey enregistrée.</p>`}
    ${supported ? `<button class="btn primary sm" type="button" data-add>Ajouter une passkey sur cet appareil</button>`
    : `<p class="small muted">Passkeys indisponibles ici : ouvrez l'application en HTTPS (ou sur localhost).</p>`}`;
  el.querySelector("[data-add]")?.addEventListener("click", async (e) => {
    e.target.disabled = true;
    try {
      const { challenge_id: id, options } = await api("/api/auth/passkeys/register/options", { method: "POST" });
      const credential = await createPasskey(options);
      await api("/api/auth/passkeys/register", { method: "POST", body: { challenge_id: id, credential, device: deviceName() } });
      toast("Passkey ajoutée");
    } catch (err) { toast(err.status ? err.message : passkeyError(err)); }
    passkeySection(el);
  });
  el.querySelectorAll("[data-del]").forEach((b) => b.addEventListener("click", async () => {
    if (!confirm("Supprimer cette passkey ? L'appareil ne pourra plus servir à vous connecter.")) return;
    try { await api(`/api/auth/passkeys/${b.dataset.del}`, { method: "DELETE" }); toast("Passkey supprimée"); }
    catch (err) { toast(err.message); }
    passkeySection(el);
  }));
}

// ------------------------------------------------------------------ notifications push
/** Affiche l'activation des notifications push dans `el`. */
export async function pushSection(el) {
  let s;
  try { s = await pushState(); } catch { s = { supported: false }; }
  const status = !s.supported ? "Non disponibles dans ce navigateur (sur iPhone : installez d'abord l'application sur l'écran d'accueil)."
    : !s.configured ? "Non configurées sur le serveur (clé VAPID absente)."
      : s.permission === "denied" ? "Bloquées dans les réglages du navigateur pour ce site."
        : s.subscribed ? "Activées sur cet appareil : vous êtes prévenu même application fermée." : "Désactivées sur cet appareil.";
  const usable = s.supported && s.configured && s.permission !== "denied";
  el.innerHTML = `<h3>Notifications sur cet appareil</h3><p class="small muted" style="margin-top:0">${esc(status)}</p>
    ${usable ? `<div style="display:flex;gap:8px;flex-wrap:wrap">
      <button class="btn sm ${s.subscribed ? "" : "primary"}" type="button" data-toggle>${s.subscribed ? "Désactiver" : "Activer les notifications"}</button>
      ${s.subscribed ? `<button class="btn sm" type="button" data-test>Envoyer un test</button>` : ""}</div>` : ""}`;
  el.querySelector("[data-toggle]")?.addEventListener("click", async (e) => {
    e.target.disabled = true;
    try {
      if (s.subscribed) { await disablePush(); toast("Notifications désactivées"); }
      else { await enablePush(); toast("Notifications activées"); }
    } catch (err) { toast(err.message); }
    pushSection(el);
  });
  el.querySelector("[data-test]")?.addEventListener("click", async () => {
    try { await api("/api/push/test", { method: "POST" }); toast("Notification envoyée"); }
    catch (err) { toast(err.message); }
  });
}

// ------------------------------------------------------------------ « Est-ce bien vous ? »
/**
 * Envoie la réponse du client. Pour « oui », si le client a une passkey, la biométrie est
 * demandée sur l'appareil (signature d'un défi lié à cette opération).
 */
export async function answerConfirmation(transactionId, answer) {
  const base = `/api/me/transactions/${encodeURIComponent(transactionId)}/confirm`;
  const body = { answer };
  if (answer === "YES") {
    const opt = await api(`${base}/options`, { method: "POST" });
    if (opt.passkey) {
      if (!passkeySupported()) throw new Error("Validation biométrique impossible sur cet appareil");
      try { body.credential = await usePasskey(opt.options); }
      catch (e) { throw new Error(passkeyError(e)); }
      body.challenge_id = opt.challenge_id;
    }
  }
  return api(base, { method: "POST", body });
}

/** Boutons « Oui, c'est moi » / « Non, ce n'est pas moi » (à activer avec bindConfirmButtons). */
export function confirmButtons(transactionId) {
  return `<div class="confirm-ask" data-tx="${esc(transactionId)}"><b>Est-ce bien vous ?</b>
    <div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:6px">
      <button class="btn ok sm" type="button" data-answer="YES">Oui, c'est moi</button>
      <button class="btn danger sm" type="button" data-answer="NO">Non, ce n'est pas moi</button></div></div>`;
}

/** Active les boutons de confirmation présents dans `root` ; `onDone` après la réponse. */
export function bindConfirmButtons(root, onDone) {
  root.querySelectorAll(".confirm-ask").forEach((box) => box.querySelectorAll("[data-answer]").forEach((b) => {
    b.addEventListener("click", async () => {
      box.querySelectorAll("button").forEach((x) => { x.disabled = true; });
      try {
        const r = await answerConfirmation(box.dataset.tx, b.dataset.answer);
        toast(r.answer === "YES" ? (r.verified ? "Confirmé par biométrie, merci" : "Confirmation transmise, merci")
          : "Opération signalée : notre équipe la traite en priorité");
        onDone?.();
      } catch (err) {
        toast(err.message);
        box.querySelectorAll("button").forEach((x) => { x.disabled = false; });
      }
    });
  }));
}
