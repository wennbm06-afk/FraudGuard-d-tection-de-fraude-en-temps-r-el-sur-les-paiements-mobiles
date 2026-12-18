// Composants d'interface réutilisables : badges, tableaux, pagination, KPI, notification,
// panneau latéral (détail) et fenêtre modale (formulaires).
import { $, $$, esc } from "./dom.js";
import { int, label } from "./format.js";

// ------------------------------------------------------------------ petits éléments
export const badge = (v, text) => (v ? `<span class="badge b-${esc(v)}">${esc(text ?? label(v))}</span>` : "");

/** Codes des règles déclenchées (« R03_MONTANT_ELEVE,R06… ») affichés en pastilles « R03 ». */
export const ruleTags = (hits) => (hits
  ? String(hits).split(",").filter(Boolean).map((c) => `<span class="rule-tag" title="${esc(c)}">${esc(c.split("_")[0])}</span>`).join("")
  : "<span class='muted'>–</span>");

/** Score du modèle (0-1) : barre + valeur. */
export const scoreBar = (s) => (s == null ? "–" : `<span class="score-bar"><i><b style="width:${Math.round(s * 100)}%"></b></i><span class="num">${Number(s).toFixed(3)}</span></span>`);

export function kpi(title, value, sub = "", tone = "") {
  return `<div class="kpi ${tone}"><div class="label">${esc(title)}</div><div class="value">${value}</div><div class="sub">${sub}</div></div>`;
}

export const spinner = () => `<div class="empty"><div class="spinner" style="margin:0 auto"></div></div>`;

// ------------------------------------------------------------------ tableaux
/**
 * Tableau HTML. `cols` : [{ label, key | html(item), r (aligné à droite) }].
 * Avec `onRow`, les lignes sont cliquables (voir bindRows).
 */
export function table(cols, items, { onRow, empty = "Aucun résultat" } = {}) {
  if (!items.length) return `<div class="table-wrap"><div class="empty">${esc(empty)}</div></div>`;
  const head = cols.map((c) => `<th class="${c.r ? "r" : ""}">${esc(c.label)}</th>`).join("");
  const body = items.map((it, i) => `<tr class="${onRow ? "click" : ""}" data-i="${i}">${cols.map((c) => `<td class="${c.r ? "r" : ""}">${c.html ? c.html(it) : esc(it[c.key] ?? "–")}</td>`).join("")}</tr>`).join("");
  return `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
}

export function bindRows(root, items, onRow) {
  $$("tbody tr.click", root).forEach((tr) => tr.addEventListener("click", () => onRow(items[+tr.dataset.i])));
}

export function pager(total, page, size, onPage) {
  const pages = Math.max(1, Math.ceil(total / size));
  const id = `p${Math.random().toString(36).slice(2, 8)}`;
  setTimeout(() => {
    const el = document.getElementById(id);
    if (!el) return;
    el.querySelector("[data-prev]").onclick = () => onPage(page - 1);
    el.querySelector("[data-next]").onclick = () => onPage(page + 1);
  });
  return `<div class="pager" id="${id}"><span>${int(total)} résultat(s) · page ${page} / ${pages}</span>
    <div><button class="btn sm" data-prev ${page <= 1 ? "disabled" : ""}>← Précédent</button>
    <button class="btn sm" data-next ${page >= pages ? "disabled" : ""}>Suivant →</button></div></div>`;
}

// ------------------------------------------------------------------ notification, panneau, modale
export function toast(msg) {
  const t = $("#toast");
  t.textContent = msg;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 3000);
}

export function openDrawer(html) {
  $("#drawer-body").innerHTML = html;
  $("#drawer").classList.add("open");
  $("#drawer").setAttribute("aria-hidden", "false");
  $("#drawer-backdrop").hidden = false;
}

export function closeDrawer() {
  $("#drawer").classList.remove("open");
  $("#drawer").setAttribute("aria-hidden", "true");
  $("#drawer-backdrop").hidden = true;
}

/** En-tête standard du panneau latéral avec bouton de fermeture. */
export function drawerHead(title, subtitle = "", right = "") {
  return `<div class="drawer-head"><button class="icon-btn" data-x aria-label="Fermer">✕</button>
    <div style="min-width:0"><h2>${title}</h2>${subtitle ? `<div class="mono muted">${subtitle}</div>` : ""}</div>
    ${right ? `<div style="margin-left:auto">${right}</div>` : ""}</div>`;
}
export const bindDrawerClose = () => { $("#drawer-body [data-x]").onclick = closeDrawer; };

/**
 * Fenêtre modale. Si elle contient un formulaire, `onSubmit(données, form)` est appelé à l'envoi ;
 * la modale se ferme en cas de succès, l'erreur est affichée sinon.
 */
export function modal(html, onSubmit) {
  const m = $("#modal");
  $("#modal-body").innerHTML = html;
  m.hidden = false;
  const close = () => { m.hidden = true; };
  $$("[data-close]", m).forEach((b) => b.addEventListener("click", close));
  m.onclick = (e) => { if (e.target === m) close(); };
  const form = $("form", m);
  if (form && onSubmit) {
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const btn = $("button[type=submit]", form);
      btn.disabled = true;
      try { await onSubmit(Object.fromEntries(new FormData(form)), form); close(); }
      catch (err) { toast(err.message); }
      finally { btn.disabled = false; }
    });
  }
  return close;
}

/** Onglets (boutons dans un conteneur) : met à jour l'onglet actif et appelle onChange(valeur). */
export function tabs(container, onChange) {
  $$("button", container).forEach((b) => b.addEventListener("click", () => {
    $$("button", container).forEach((x) => x.classList.toggle("on", x === b));
    onChange(b.dataset.v);
  }));
}
