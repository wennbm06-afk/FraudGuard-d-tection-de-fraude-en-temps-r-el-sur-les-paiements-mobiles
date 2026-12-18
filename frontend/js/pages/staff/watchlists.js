// Listes noire / blanche : consultation, ajout (identifiant pseudonymisé côté serveur), retrait.
import { api } from "../../lib/api.js";
import { $, $$, esc } from "../../lib/dom.js";
import { dt, short } from "../../lib/format.js";
import { badge, modal, table, toast } from "../../lib/ui.js";

const COLUMNS = [
  { label: "Liste", html: (w) => (w.list_type === "BLACK" ? badge("BLOCK", "Noire") : badge("APPROVE", "Blanche")) },
  { label: "Type", html: (w) => (w.entity_type === "ACCOUNT" ? "Compte" : "Bénéficiaire") },
  { label: "Identifiant", html: (w) => `<span class="mono">${esc(w.label)}</span>` },
  { label: "Motif", html: (w) => `<span style="white-space:normal">${esc(w.reason)}</span>` },
  { label: "Ajouté par", key: "created_by" },
  { label: "Le", html: (w) => dt(w.created_at) },
  { label: "Expire", html: (w) => (w.expires_at ? dt(w.expires_at) : "jamais") },
  { label: "État", html: (w) => (w.active ? badge("ACTIVE") : badge("CLOSED", "Expiré")) },
  { label: "", html: (w) => `<button class="btn sm danger" data-del="${w.id}">Retirer</button>` },
];

/**
 * Formulaire d'ajout. `preset` peut fixer la liste, le type et une clé déjà pseudonymisée
 * (ajout depuis une fiche transaction ou un profil de compte).
 */
export function addToList(preset, done) {
  const target = preset.key
    ? `<p class="small muted">Clé pseudonymisée : <span class="mono">${esc(short(preset.key, 20))}</span></p>`
    : `<label>Liste<select name="list_type"><option value="BLACK">Liste noire (blocage)</option><option value="WHITE">Liste blanche (confiance)</option></select></label>
       <label>Type<select name="entity_type"><option value="BENEFICIARY">Bénéficiaire</option><option value="ACCOUNT">Compte émetteur</option></select></label>
       <label>Identifiant<input name="value" placeholder="ACC-0000042, C1234567 ou M1234567" required></label>`;
  modal(`<h2>${preset.list_type === "WHITE" ? "Liste blanche" : "Liste noire"}</h2><form class="mt">${target}
      <label>Motif<textarea name="reason" required minlength="3" placeholder="Signalement, enquête, partenaire de confiance…"></textarea></label>
      <label>Validité (jours, vide = permanente)<input name="days" type="number" min="1" max="3650"></label>
      <div class="foot"><button class="btn" type="button" data-close>Annuler</button><button class="btn primary" type="submit">Ajouter</button></div></form>`,
  async (d) => {
    await api("/api/watchlists", { method: "POST", body: { ...preset, ...d, days: d.days ? +d.days : null } });
    toast("Ajouté : pris en compte par le scoring temps réel sous 60 s");
    done?.();
  });
}

export async function watchlists(view) {
  view.innerHTML = `<div class="card"><div class="card-head"><div><h2>Listes noire et blanche</h2>
      <p class="small muted" style="margin:4px 0 0">Liste noire : blocage systématique (règle R09). Liste blanche : bénéficiaires de confiance,
      les règles de vérification sont neutralisées (jamais un blocage). Les identifiants sont pseudonymisés (SHA-256 salé) dès la saisie.</p></div>
      <button class="btn primary" id="add">+ Ajouter</button></div><div id="list"></div></div>`;
  const load = async () => {
    const items = await api("/api/watchlists");
    $("#list").innerHTML = table(COLUMNS, items, { empty: "Aucune entrée" });
    $$("[data-del]").forEach((b) => b.addEventListener("click", async () => {
      await api(`/api/watchlists/${b.dataset.del}`, { method: "DELETE" });
      toast("Entrée retirée");
      load();
    }));
  };
  $("#add").onclick = () => addToList({}, load);
  await load();
}
