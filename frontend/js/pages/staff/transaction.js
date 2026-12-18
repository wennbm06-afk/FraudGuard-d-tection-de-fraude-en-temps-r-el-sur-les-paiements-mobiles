// Fiche transaction (panneau latéral) : score, décision expliquée, règles, dossier d'enquête,
// chronologie et autres opérations du compte. Point central du travail de l'analyste.
import { api } from "../../lib/api.js";
import { $, $$, esc } from "../../lib/dom.js";
import { dt, label, mad, short } from "../../lib/format.js";
import { badge, bindDrawerClose, drawerHead, openDrawer, scoreBar, table, toast } from "../../lib/ui.js";
import { showAccount } from "./account.js";
import { addToList } from "./watchlists.js";

const CLOSING = ["CONFIRMED_FRAUD", "FALSE_POSITIVE"];
let analysts = null; // liste chargée une fois (affectation des dossiers)

export async function showTransaction(id, onChange) {
  openDrawer(`${drawerHead("Transaction")}<div class="drawer-content"><div class="spinner"></div></div>`);
  bindDrawerClose();
  let t;
  try { t = await api(`/api/transactions/${encodeURIComponent(id)}`); }
  catch (e) {
    openDrawer(`${drawerHead("Transaction")}<div class="drawer-content"><div class="empty">${esc(e.message)}</div></div>`);
    bindDrawerClose();
    return;
  }
  analysts ??= await api("/api/analysts").catch(() => []);

  openDrawer(`${drawerHead(`${esc(label(t.type))} · ${mad(t.amount)}`, esc(t.transaction_id), badge(t.decision))}
    <div class="drawer-content">
      ${scoreCard(t)}${infoCard(t)}${factorsCard(t)}${rulesCard(t)}${caseCard(t)}${timelineCard(t)}${accountHistoryCard(t)}
    </div>`);
  bindDrawerClose();
  $("[data-acc]").onclick = () => showAccount(t.account_key);
  $("[data-bl]")?.addEventListener("click", () => addToList({ list_type: "BLACK", entity_type: "BENEFICIARY", key: t.dest_key }));
  $("[data-wl]")?.addEventListener("click", () => addToList({ list_type: "WHITE", entity_type: "BENEFICIARY", key: t.dest_key }));
  bindCaseForm(t, onChange);
}

// ------------------------------------------------------------------ cartes de la fiche
function scoreCard(t) {
  const score = t.score ?? 0;
  const color = score >= 0.5 ? "var(--danger)" : score >= 0.2 ? "var(--warn)" : "var(--ok)";
  const truth = t.is_fraud === 1 ? "Étiquette PaySim : <b style='color:var(--danger)'>fraude</b>"
    : t.is_fraud === 0 ? "Étiquette PaySim : légitime" : "Étiquette inconnue (temps réel)";
  return `<div class="card"><div class="gauge">
    <div class="gauge-ring" style="--p:${Math.round(score * 100)};--gc:${color}"><span>${(score * 100).toFixed(0)}%</span></div>
    <div><div class="muted small">Score de fraude (modèle v${esc(t.model_version || "?")})</div>
      <div><b>${esc(label(t.decision))}</b> — motif : ${esc(t.decision_reason || "–")}</div>
      <div class="small muted">${truth}</div></div></div></div>`;
}

function infoCard(t) {
  const fact = (k, v) => `<div><dt>${k}</dt><dd>${v}</dd></div>`;
  return `<div class="card"><h3>Informations</h3><dl class="facts">
      ${fact("Date", dt(t.event_ts))}${fact("Scorée le", dt(t.scored_ts))}
      ${fact("Canal", esc(t.channel || "–"))}${fact("Région", esc(t.location || "–"))}
      ${fact("Source", badge(t.score_source))}${fact("Compte (pseudonyme)", `<span class="mono">${esc(short(t.account_key, 20))}</span>`)}
      ${fact("Bénéficiaire (pseudonyme)", `<span class="mono">${esc(short(t.dest_key, 20))}</span>`)}</dl>
    <div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:12px">
      <button class="btn sm" type="button" data-acc>Profil de risque du compte</button>
      ${t.dest_key ? `<button class="btn sm danger" type="button" data-bl>Bénéficiaire en liste noire</button>
        <button class="btn sm" type="button" data-wl>Bénéficiaire de confiance</button>` : ""}</div></div>`;
}

function factorsCard(t) {
  const factors = String(t.top_factors || "").split(",").filter(Boolean);
  const body = factors.length
    ? `<p class="small muted" style="margin-top:0">Facteurs qui écartent le plus cette opération du comportement habituel
        (contribution = poids du modèle × écart à la moyenne).</p>
       ${factors.map((f, i) => `<div class="factor"><span>${i + 1}. ${esc(f)}</span></div>`).join("")}`
    : `<p class="muted small" style="margin:0">Aucun facteur marquant : opération conforme au profil moyen.</p>`;
  return `<div class="card"><h3>Pourquoi ce score ?</h3>${body}</div>`;
}

function rulesCard(t) {
  const body = t.rules.length
    ? `<div class="rule-list">${t.rules.map((r) => `<div class="rule-item">
        ${badge(r.action === "BLOCK" ? "BLOCK" : "REVIEW", r.action === "BLOCK" ? "Bloquante" : "Vérification")}
        <div><b>${esc(r.code)}</b><br>${esc(r.name)}</div></div>`).join("")}</div>`
    : `<div class="muted small">Aucune règle déclenchée${t.decision !== "APPROVE" ? " : décision issue du score du modèle." : "."}</div>`;
  return `<div class="card"><h3>Règles métier déclenchées</h3>${body}</div>`;
}

function caseCard(t) {
  const c = t.case;
  const statuses = ["NEW", "IN_PROGRESS", ...CLOSING]
    .map((s) => `<option value="${s}" ${c?.status === s ? "selected" : ""}>${label(s)}</option>`).join("");
  const people = `<option value="">— non affecté —</option>`
    + analysts.map((a) => `<option value="${esc(a.username)}" ${c?.assignee === a.username ? "selected" : ""}>${esc(a.full_name)}</option>`).join("");
  return `<div class="card"><h3>Dossier d'enquête ${c ? badge(c.status) : ""}</h3>${clientAnswer(c)}
    <form id="case-form">
      <div class="grid g2"><label>Statut<select name="status">${statuses}</select></label><label>Affecté à<select name="assignee">${people}</select></label></div>
      <label>Commentaire<textarea name="comment" placeholder="Constat, contact client, justification (obligatoire pour clôturer)"></textarea></label>
      <div style="display:flex;gap:8px;flex-wrap:wrap"><button class="btn primary" type="submit">Enregistrer</button>
        <button class="btn danger" type="button" data-quick="CONFIRMED_FRAUD">Confirmer la fraude</button>
        <button class="btn ok" type="button" data-quick="FALSE_POSITIVE">Faux positif</button></div>
    </form></div>`;
}

/** Réponse du titulaire à « Est-ce bien vous ? » (information : la décision reste à l'analyste). */
function clientAnswer(c) {
  if (!c) return "";
  if (!c.client_answer) {
    return `<p class="small muted" style="margin-top:0">Client : confirmation demandée, pas encore de réponse.</p>`;
  }
  const yes = c.client_answer === "YES";
  return `<div class="client-answer ${yes ? "yes" : "no"}"><b>${yes ? "Le client confirme être l'auteur" : "Le client déclare ne pas être l'auteur"}</b>
    <div class="small">${c.client_verified ? "Réponse signée par passkey (biométrie sur son appareil)" : "Réponse sans vérification biométrique"} · ${dt(c.client_answered_at)}</div></div>`;
}

const EVENT_TEXT = {
  OPENED: (e) => `Dossier ouvert${e.comment ? ` — ${esc(e.comment)}` : ""}`,
  STATUS: (e) => `Statut : ${esc(label(e.from_value))} → <b>${esc(label(e.to_value))}</b>${e.comment ? `<br>« ${esc(e.comment)} »` : ""}`,
  ASSIGN: (e) => `Affectation : ${esc(e.from_value || "—")} → <b>${esc(e.to_value || "—")}</b>`,
  COMMENT: (e) => `« ${esc(e.comment)} »`,
  CLIENT: (e) => `<b>Réponse du client : ${e.to_value === "YES" ? "« c'est moi »" : "« ce n'est pas moi »"}</b>${e.comment ? `<br>${esc(e.comment)}` : ""}`,
};

function timelineCard(t) {
  const body = t.events.length
    ? `<ul class="timeline">${t.events.map((e) => `<li><div class="when">${dt(e.ts)} · ${esc(e.username)}</div>${EVENT_TEXT[e.event]?.(e) ?? esc(e.event)}</li>`).join("")}</ul>`
    : `<div class="muted small">Aucun événement</div>`;
  return `<div class="card"><h3>Chronologie</h3>${body}</div>`;
}

function accountHistoryCard(t) {
  return `<div class="card"><h3>Autres opérations du compte</h3>${table([
    { label: "Date", html: (x) => dt(x.event_ts) }, { label: "Type", html: (x) => esc(label(x.type)) },
    { label: "Montant", r: true, html: (x) => mad(x.amount) }, { label: "Score", html: (x) => scoreBar(x.score) },
    { label: "Décision", html: (x) => badge(x.decision) },
  ], t.account_history, { empty: "Aucune autre opération" })}</div>`;
}

// ------------------------------------------------------------------ actions sur le dossier
function bindCaseForm(t, onChange) {
  const form = $("#case-form");
  const submit = async (forcedStatus) => {
    const data = Object.fromEntries(new FormData(form));
    if (forcedStatus) data.status = forcedStatus;
    if (CLOSING.includes(data.status) && !data.comment.trim()) {
      toast("Un commentaire est obligatoire pour clôturer le dossier");
      form.comment.focus();
      return;
    }
    try {
      await api(`/api/cases/${encodeURIComponent(t.transaction_id)}`, {
        method: "PATCH", body: { status: data.status, assignee: data.assignee, comment: data.comment || null },
      });
      toast("Dossier mis à jour");
      onChange?.();
      showTransaction(t.transaction_id, onChange);
    } catch (e) { toast(e.message); }
  };
  form.addEventListener("submit", (e) => { e.preventDefault(); submit(); });
  $$("[data-quick]", form).forEach((b) => b.addEventListener("click", () => submit(b.dataset.quick)));
}
