// Écran de connexion : identifiant + mot de passe, puis code TOTP si la 2FA est activée.
import { api, session } from "./lib/api.js";
import { $ } from "./lib/dom.js";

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
}
