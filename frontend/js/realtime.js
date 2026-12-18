// Temps réel : flux SSE des décisions (équipe risque) et compteurs du menu.
import { api, session } from "./lib/api.js";
import { $ } from "./lib/dom.js";
import { label } from "./lib/format.js";
import { toast } from "./lib/ui.js";

let stream = null;

/**
 * Ouvre le flux Server-Sent Events `/api/stream` (une seule fois).
 * Chaque décision est transmise à la page affichée (ctx.onScore) ; les décisions
 * REVIEW / BLOCK déclenchent une notification et la mise à jour du compteur de dossiers.
 */
export function connectStream(ctx) {
  if (ctx.user.role === "client" || stream) return;
  const live = $("#live");
  live.hidden = false;
  stream = new EventSource(`/api/stream?token=${encodeURIComponent(session.get().token)}`);
  stream.onopen = () => { live.classList.add("on"); $("#live-label").textContent = "temps réel"; };
  stream.onerror = () => { live.classList.remove("on"); $("#live-label").textContent = "reconnexion…"; };
  stream.addEventListener("score", (ev) => {
    const s = JSON.parse(ev.data);
    ctx.onScore?.(s);
    if (s.decision !== "APPROVE") {
      toast(`${label(s.decision)} : ${label(s.type)} de ${Number(s.amount).toLocaleString("fr-FR")} MAD`);
      refreshCaseCount();
    }
  });
  stream.addEventListener("client", (ev) => { // réponse d'un titulaire à « Est-ce bien vous ? »
    const c = JSON.parse(ev.data);
    toast(c.answer === "NO" ? "Un client déclare ne pas être l'auteur d'une opération : priorité haute"
      : `Un client confirme être l'auteur d'une opération${c.verified ? " (biométrie)" : ""}`);
    refreshCaseCount();
  });
}

export function closeStream() {
  stream?.close();
  stream = null;
}

function setCounter(ids, n) {
  ids.forEach((id) => {
    const el = document.getElementById(id);
    if (el) { el.hidden = !n; el.textContent = n > 999 ? "999+" : n; }
  });
}

/** Pastille « dossiers ouverts » du menu de l'équipe risque. */
export async function refreshCaseCount() {
  if (!document.getElementById("cnt-cases")) return;
  try {
    const d = await api("/api/cases", { query: { status: "open", page_size: 1 } });
    setCounter(["cnt-cases"], d.total);
  } catch { /* indicatif */ }
}

/** Pastille « alertes non lues » de l'application client. */
export async function refreshBell(ctx) {
  if (ctx.user?.role !== "client") return;
  try {
    const d = await api("/api/me/notifications");
    setCounter(["cnt-notifications", "bn-notifications"], d.unread);
  } catch { /* indicatif */ }
}
