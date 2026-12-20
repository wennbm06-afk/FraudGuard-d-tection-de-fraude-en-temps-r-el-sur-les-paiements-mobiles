// Règles métier (administrateur) : activation, action, sévérité et paramètres de chaque règle.
// Les modifications sont rechargées par la couche speed en moins de 60 s et tracées dans l'audit.
import { api } from "../../lib/api.js";
import { $, $$, esc } from "../../lib/dom.js";
import { dt, label } from "../../lib/format.js";
import { badge, toast } from "../../lib/ui.js";

const PARAM_LABELS = {
  factor: "Facteur du plafond", min_amount: "Montant minimum (MAD)", types: "Types concernés",
  max_tx_1h: "Transactions max. / heure", min_ratio: "Part du solde (0-1)", start_hour: "Heure de début (UTC)",
  end_hour: "Heure de fin (UTC)", max_tenure_days: "Ancienneté max. (jours)",
  include_paysim: "Appliquer aux données PaySim",
};

const BOOLEANS = ["include_paysim"]; // paramètres oui / non

export async function rules(view) {
  const list = await api("/api/admin/rules");
  const ref = await api("/api/reference");
  view.innerHTML = `<div class="card" style="margin-bottom:16px"><h2>Moteur de règles métier</h2><p class="small muted" style="margin:6px 0 0">
    Les règles complètent le modèle ML par des contrôles explicables. Une règle <b>bloquante</b> rejette la transaction ; une règle de <b>vérification</b> ouvre un dossier d'enquête.
    Les modifications sont appliquées par la couche temps réel en moins de 60 s et tracées dans le journal d'audit.</p></div><div class="rules" id="rules"></div>`;
  const render = (r) => {
    const params = Object.entries(r.params || {}).map(([k, v]) => k === "types"
      ? `<label>${PARAM_LABELS[k] || k}<select name="${k}" multiple size="${ref.types.length}">${ref.types.map((t) => `<option value="${t}" ${v.includes(t) ? "selected" : ""}>${label(t)}</option>`).join("")}</select></label>`
      : BOOLEANS.includes(k)
      ? `<label>${PARAM_LABELS[k] || k}<select name="${k}"><option value="">Non</option><option value="1" ${v ? "selected" : ""}>Oui</option></select></label>`
      : `<label>${PARAM_LABELS[k] || k}<input name="${k}" type="number" step="any" min="0" value="${esc(v)}"></label>`).join("");
    return `<form class="card rule-card ${r.enabled ? "" : "off"}" data-code="${esc(r.code)}">
      <label class="switch" title="Activer / désactiver"><input type="checkbox" name="enabled" ${r.enabled ? "checked" : ""}><span></span></label>
      <div><div class="rule-meta"><b>${esc(r.code)}</b> ${esc(r.name)} ${badge(r.action === "BLOCK" ? "BLOCK" : "REVIEW", r.action === "BLOCK" ? "Bloquante" : "Vérification")} ${badge(["", "LOW", "MEDIUM", "HIGH"][r.severity], `Sévérité ${r.severity}`)}</div>
      <div class="small muted" style="margin-top:4px">${esc(r.description)}</div>
      <div class="rule-params"><label>Action<select name="action"><option value="REVIEW" ${r.action === "REVIEW" ? "selected" : ""}>Vérification</option><option value="BLOCK" ${r.action === "BLOCK" ? "selected" : ""}>Blocage</option></select></label>
      <label>Sévérité<select name="severity">${[1, 2, 3].map((s) => `<option ${r.severity === s ? "selected" : ""}>${s}</option>`).join("")}</select></label>${params}</div>
      <div style="display:flex;gap:8px;align-items:center;margin-top:12px;flex-wrap:wrap"><button class="btn primary sm" type="submit">Enregistrer</button><button class="btn sm" type="button" data-reset>Valeurs par défaut</button>
      <span class="small muted">Modifiée par ${esc(r.updated_by || "—")} le ${dt(r.updated_at)}</span></div></div></form>`;
  };
  const mount = () => {
    $("#rules").innerHTML = list.map(render).join("");
    $$("#rules form").forEach((form) => {
      const code = form.dataset.code;
      const save = async () => {
        const rule = list.find((x) => x.code === code);
        const params = {};
        Object.keys(rule.params || {}).forEach((k) => {
          params[k] = k === "types" ? [...form[k].selectedOptions].map((o) => o.value) 
            : BOOLEANS.includes(k) ? form[k].value === "1" : Number(form[k].value);
        });
        try {
          const updated = await api(`/api/admin/rules/${code}`, { method: "PUT", body: { enabled: form.enabled.checked, action: form.action.value, severity: +form.severity.value, params } });
          list[list.indexOf(rule)] = updated;
          mount();
          toast(`Règle ${code} enregistrée`);
        } catch (e) { toast(e.message); }
      };
      form.addEventListener("submit", (e) => { e.preventDefault(); save(); });
      form.enabled.addEventListener("change", save);
      $("[data-reset]", form).onclick = async () => {
        const updated = await api(`/api/admin/rules/${code}/reset`, { method: "POST" });
        list[list.findIndex((x) => x.code === code)] = updated;
        mount();
        toast(`Règle ${code} réinitialisée`);
      };
    });
  };
  mount();
}
