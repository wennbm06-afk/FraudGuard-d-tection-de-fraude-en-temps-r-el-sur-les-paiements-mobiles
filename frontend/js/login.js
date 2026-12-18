// Écran de connexion : identifiant + mot de passe, puis code TOTP si la 2FA est activée ;
// ou passkey (empreinte, Face ID, Windows Hello), sans mot de passe.
import { api, session } from "./lib/api.js";
import { $ } from "./lib/dom.js";
import { passkeyError, passkeySupported, usePasskey } from "./lib/webauthn.js";

/** Affiche le formulaire ; `onSuccess` est appelé une fois le jeton obtenu. */
export function showLogin(onSuccess) {
  $("#shell").hidden = true;
  $("#login").hidden = false;
  history.replaceState(null, "", "/");
  $("#login-form").onsubmit = async (e) => {
    e.preventDefault();
    const error = $("#login-error");
    const button = $("button[type=submit]", e.target);
    error.hidden = true;
    button.disabled = true;
    try {
      const r = await api("/api/auth/login", { method: "POST", body: Object.fromEntries(new FormData(e.target)) });
      session.set({ token: r.token });
      onSuccess();
    } catch (ex) {
      if (ex.message === "OTP_REQUIRED") { // le serveur demande le code à 6 chiffres
        $("#otp-row").hidden = false;
        $("#otp-row input").required = true;
        $("#otp-row input").focus();
        error.textContent = "Saisissez le code de votre application d'authentification";
      } else {
        error.textContent = ex.message; // identifiants incorrects, compte verrouillé (423)…
      }
      error.hidden = false;
    } finally {
      button.disabled = false;
    }
  };
  const pk = $("#passkey-login");
  pk.hidden = !passkeySupported();
  pk.onclick = async () => {
    const error = $("#login-error");
    error.hidden = true;
    pk.disabled = true;
    try {
      // Identifiant facultatif : sans lui, le navigateur propose les passkeys de l'appareil
      const username = $("#login-form").username.value.trim() || null;
      const opt = await api("/api/auth/passkeys/login/options", { method: "POST", body: { username } });
      const credential = await usePasskey(opt.options);
      const r = await api("/api/auth/passkeys/login", { method: "POST", body: { challenge_id: opt.challenge_id, credential } });
      session.set({ token: r.token });
      onSuccess();
    } catch (ex) {
      error.textContent = ex.status ? ex.message : passkeyError(ex);
      error.hidden = false;
    } finally {
      pk.disabled = false;
    }
  };
}
