// Alertes du client : opérations retenues ou refusées (« Est-ce bien vous ? »), résultat des
// vérifications.
import { api } from "../../lib/api.js";
import { $, esc } from "../../lib/dom.js";
import { dt } from "../../lib/format.js";
import { bindConfirmButtons, confirmButtons } from "../../security.js";

const NOTIF_ICON = { info: "ℹ️", success: "✅", warning: "⚠️", danger: "⛔" };

export async function alerts(view, ctx) {
  const d = await api("/api/me/notifications");
  view.innerHTML = `<div class="card-head"><h2>Notifications</h2>${d.unread ? `<button class="btn sm" id="read">Tout marquer comme lu</button>` : ""}</div>
    <div class="card">${d.items.length ? d.items.map((n) => `<div class="notif ${n.read_at ? "" : "unread"}"><div style="display:flex;gap:10px">
      <span aria-hidden="true">${NOTIF_ICON[n.level] || ""}</span><div style="min-width:0"><b>${esc(n.title)}</b><div class="small">${esc(n.body)}</div>
      <div class="small muted">${dt(n.ts)}</div>${n.pending ? confirmButtons(n.transaction_id) : ""}</div></div></div>`).join("") : `<div class="empty">Aucune notification pour le moment</div>`}</div>`;
  const read = async () => { await api("/api/me/notifications/read", { method: "POST" }); ctx.refreshBell?.(); };
  $("#read")?.addEventListener("click", async () => { await read(); alerts(view, ctx); });
  bindConfirmButtons(view, () => { alerts(view, ctx); ctx.refreshBell?.(); });
  if (d.unread) setTimeout(() => read().catch(() => {}), 4000);
}
