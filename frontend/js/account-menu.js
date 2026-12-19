// Menu du compte (équipe risque) : mot de passe, double authentification, passkeys, déconnexion.
import { api } from "./lib/api.js";
import { $, esc } from "./lib/dom.js";
import { label } from "./lib/format.js";
import { modal, toast } from "./lib/ui.js";
import { passkeySection } from "./security.js";

export function accountMenu(ctx) {
  const u = ctx.user;
  modal(`<h2>${esc(u.full_name)}</h2><p class="muted small">${esc(u.username)} · ${esc(label(u.role))}</p>
    <form class="mt"><h3>Changer de mot de passe</h3>
      <label>Mot de passe actuel<input type="password" name="current_password" required></label>
      <label>Nouveau mot de passe<input type="password" name="new_password" minlength="8" required></label>
      <div class="foot"><button class="btn primary" type="submit">Enregistrer le mot de passe</button></div>
    </form>
    <div class="mt"><h3>Double authentification (TOTP)</h3>
      <p class="small muted">${u.totp_enabled ? "Activée : un code à 6 chiffres est demandé à chaque connexion." : "Désactivée. Recommandée pour les comptes administrateur et analyste."}</p>
      <button class="btn sm" type="button" id="tfa">${u.totp_enabled ? "Désactiver la 2FA" : "Activer la 2FA"}</button></div>
    <div class="mt" id="sec-passkeys"></div>
    <div class="mt" style="border-top:1px solid var(--border);padding-top:14px"><button class="btn danger block" type="button" id="logout">Se déconnecter</button></div>`,
  async (d) => { await api("/api/auth/password", { method: "POST", body: d }); toast("Mot de passe modifié"); });
  $("#logout").onclick = ctx.logout;
  $("#tfa").onclick = () => (u.totp_enabled ? disable2fa(ctx) : enable2fa(ctx));
  passkeySection($("#sec-passkeys")).catch(() => {});
}

/** Étape 1 : le serveur génère un secret ; étape 2 : un premier code valide active la 2FA. */
async function enable2fa(ctx) {
  const s = await api("/api/auth/2fa/setup", { method: "POST" });
  modal(`<h2>Activer la double authentification</h2>
    <p class="small">1. Dans Google Authenticator, Microsoft Authenticator ou FreeOTP, ajoutez un compte avec cette clé (ou ouvrez le lien sur le téléphone) :</p>
    <p class="mono" style="font-size:1.05rem;letter-spacing:.08em;overflow-wrap:anywhere">${esc(s.secret.replace(/(.{4})/g, "$1 ").trim())}</p>
    <p class="small"><a href="${esc(s.uri)}">${esc(s.uri.slice(0, 48))}…</a></p>
    <form><label>2. Saisissez le code à 6 chiffres affiché<input name="code" inputmode="numeric" pattern="\\d{6}" maxlength="6" required autocomplete="one-time-code"></label>
      <div class="foot"><button class="btn" type="button" data-close>Annuler</button><button class="btn primary" type="submit">Activer</button></div></form>`,
  async (d) => {
    await api("/api/auth/2fa/enable", { method: "POST", body: d });
    ctx.user.totp_enabled = true;
    toast("Double authentification activée");
  });
}

function disable2fa(ctx) {
  modal(`<h2>Désactiver la double authentification</h2>
    <form><label>Code actuel à 6 chiffres<input name="code" inputmode="numeric" maxlength="6" required autocomplete="one-time-code"></label>
      <div class="foot"><button class="btn" type="button" data-close>Annuler</button><button class="btn danger" type="submit">Désactiver</button></div></form>`,
  async (d) => {
    await api("/api/auth/2fa/disable", { method: "POST", body: d });
    ctx.user.totp_enabled = false;
    toast("Double authentification désactivée");
  });
}
