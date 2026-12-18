// Utilisateurs (administrateur) : création, rôle, désactivation, mot de passe, état du verrouillage et de la 2FA.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt, int, label } from "../../lib/format.js";
import { badge, bindRows, modal, table, toast } from "../../lib/ui.js";

export async function users(view) {
  view.innerHTML = `<div class="card"><div class="card-head"><h2>Utilisateurs</h2><button class="btn primary" id="add">+ Nouvel utilisateur</button></div><div id="list"></div></div>`;
  const load = async () => {
    const items = await api("/api/admin/users");
    $("#list").innerHTML = table([
      { label: "Identifiant", html: (u) => `<b>${esc(u.username)}</b>` }, { label: "Nom", key: "full_name" },
      { label: "Rôle", html: (u) => badge(u.role) }, { label: "Compte bancaire", html: (u) => `<span class="mono">${esc(u.account_id || "—")}</span>` },
      { label: "État", html: (u) => (!u.active ? badge("BLOCKED", "Désactivé") : u.locked ? badge("BLOCKED", "Verrouillé") : badge("ACTIVE")) },
      { label: "2FA", html: (u) => (u.totp_enabled ? badge("APPROVE", "Activée") : `<span class="muted">non</span>`) },
      { label: "Échecs", r: true, html: (u) => int(u.failed_attempts || 0) },
      { label: "Dernière connexion", html: (u) => dt(u.last_login) }, { label: "Créé le", html: (u) => dt(u.created_at) },
    ], items, { onRow: true });
    bindRows($("#list"), items, edit);
  };
  const roleFields = (u = {}) => `<label>Rôle<select name="role">${["analyst", "admin", "client"].map((r) => `<option value="${r}" ${u.role === r ? "selected" : ""}>${label(r)}</option>`).join("")}</select></label>
    <label>Compte bancaire (clients uniquement)<input name="account_id" placeholder="ACC-0000042" pattern="ACC-\\d{7}" value="${esc(u.account_id || "")}"></label>`;
  $("#add").onclick = () => modal(`<h2>Nouvel utilisateur</h2><form class="mt"><label>Identifiant<input name="username" required pattern="[a-zA-Z0-9._\\-]{3,}"></label>
      <label>Nom complet<input name="full_name" required></label><label>Mot de passe initial<input name="password" type="password" minlength="8" required></label>${roleFields()}
      <div class="foot"><button class="btn" type="button" data-close>Annuler</button><button class="btn primary" type="submit">Créer</button></div></form>`, async (d) => {
    await api("/api/admin/users", { method: "POST", body: { ...d, account_id: d.account_id || null } });
    toast("Utilisateur créé");
    load();
  });
  const edit = (u) => modal(`<h2>${esc(u.username)}</h2><form class="mt"><label>Nom complet<input name="full_name" value="${esc(u.full_name)}" required></label>${roleFields(u)}
      <label>État<select name="active"><option value="true" ${u.active ? "selected" : ""}>Actif</option><option value="false" ${u.active ? "" : "selected"}>Désactivé</option></select></label>
      <label>Nouveau mot de passe (optionnel)<input name="password" type="password" minlength="8"></label>
      <div class="foot"><button class="btn" type="button" data-close>Annuler</button><button class="btn primary" type="submit">Enregistrer</button></div></form>`, async (d) => {
    await api(`/api/admin/users/${encodeURIComponent(u.username)}`, { method: "PATCH", body: { full_name: d.full_name, role: d.role, active: d.active === "true", account_id: d.account_id || null, password: d.password || null } });
    toast("Utilisateur mis à jour");
    load();
  });
  await load();
}
