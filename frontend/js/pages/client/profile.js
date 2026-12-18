// Profil client : informations du compte, passkeys, notifications push, mot de passe,
// confidentialité, déconnexion.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { mad } from "../../lib/format.js";
import { toast } from "../../lib/ui.js";
import { passkeySection, pushSection } from "../../security.js";

export async function profile(view, ctx) {
  const acc = await api("/api/me/account");
  view.innerHTML = `<h2 style="margin-bottom:12px">Mon profil</h2><div class="card"><dl class="facts">
    <div><dt>Nom</dt><dd>${esc(acc.full_name)}</dd></div><div><dt>Compte</dt><dd class="mono">${esc(acc.account_id)}</dd></div>
    <div><dt>Segment</dt><dd>${esc(acc.segment || "–")}</dd></div><div><dt>Région</dt><dd>${esc(acc.region || "–")}</dd></div>
    <div><dt>Client depuis</dt><dd>${esc(acc.opened_at || "–")}</dd></div><div><dt>Plafond journalier</dt><dd>${mad(acc.daily_limit ?? null)}</dd></div></dl></div>
    <div class="card" id="sec-push"></div><div class="card" id="sec-passkeys"></div>
    <div class="card"><h3>Changer de mot de passe</h3><form id="pwd"><label>Mot de passe actuel<input type="password" name="current_password" required autocomplete="current-password"></label>
    <label>Nouveau mot de passe (8 caractères min.)<input type="password" name="new_password" minlength="8" required autocomplete="new-password"></label><button class="btn primary" type="submit">Mettre à jour</button></form></div>
    <div class="card"><h3>Confidentialité</h3><p class="small muted" style="margin:0">Vos opérations sont analysées automatiquement pour vous protéger contre la fraude. Les décisions de blocage sont revues par un analyste. Vous pouvez demander l'accès ou l'effacement de vos données auprès de votre agence (RGPD / loi 09-08).</p></div>
    <button class="btn danger block" id="out">Se déconnecter</button>`;
  $("#pwd").addEventListener("submit", async (e) => {
    e.preventDefault();
    try { await api("/api/auth/password", { method: "POST", body: Object.fromEntries(new FormData(e.target)) }); toast("Mot de passe modifié"); e.target.reset(); }
    catch (err) { toast(err.message); }
  });
  $("#out").onclick = ctx.logout;
  pushSection($("#sec-push"));
  passkeySection($("#sec-passkeys")).catch((e) => { $("#sec-passkeys").textContent = e.message; });
}
