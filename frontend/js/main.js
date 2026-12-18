// Point d'entrée de l'application FraudGuard (web + mobile).
//
//   main.js          démarrage, coquille (menu adapté au rôle), navigation sans rechargement
//   routes.js        écrans disponibles par rôle
//   login.js         connexion (+ code 2FA)
//   account-menu.js  mot de passe, double authentification
//   realtime.js      flux temps réel (SSE) et compteurs
//   lib/             briques communes : api, dom, format, ui, charts, icons
//   pages/           un fichier par écran : staff/ (équipe risque), admin/, client/ (mobile)
import { accountMenu } from "./account-menu.js";
import { api, session } from "./lib/api.js";
import { $, $$, esc } from "./lib/dom.js";
import { label } from "./lib/format.js";
import { icon } from "./lib/icons.js";
import { closeDrawer, spinner } from "./lib/ui.js";
import { showLogin } from "./login.js";
import { closeStream, connectStream, refreshBell, refreshCaseCount } from "./realtime.js";
import { ROUTES, pathOf, resolve, routesFor } from "./routes.js";

/**
 * Contexte partagé avec les pages :
 * - user      : utilisateur connecté ({ username, full_name, role, account_id, totp_enabled })
 * - onScore   : rappel défini par la page pour recevoir les décisions temps réel
 * - cleanup   : rappel défini par la page pour libérer ses ressources (minuteries…)
 * - params    : paramètres de navigation (ex. type d'opération présélectionné)
 */
const ctx = {
  user: null, onScore: null, cleanup: null, params: null,
  go: navigate, logout, refreshBell: () => refreshBell(ctx),
};

// ------------------------------------------------------------------ navigation
function navigate(path, params = null) {
  const key = resolve(path, ctx.user.role);
  history.pushState(null, "", `/app/${pathOf(key)}`);
  render(key, params);
}

async function render(key, params = null) {
  const route = ROUTES[key];
  ctx.cleanup?.();
  Object.assign(ctx, { onScore: null, cleanup: null, params });
  closeDrawer();
  $("#sidebar").classList.remove("open");
  $("#page-title").textContent = route.title;
  document.title = `${route.title} · FraudGuard`;
  $$("#nav a, #bottom-nav a").forEach((a) => a.classList.toggle("on", a.dataset.route === key));
  const view = $("#view");
  view.innerHTML = spinner();
  try {
    await route.view(view, ctx);
  } catch (e) {
    view.innerHTML = `<div class="card empty">Impossible d'afficher la page : ${esc(e.message)}</div>`;
  }
  window.scrollTo(0, 0);
}

// ------------------------------------------------------------------ coquille
function buildShell() {
  const { role, full_name: name } = ctx.user;
  const entries = routesFor(role);
  let nav = "", section = "";
  for (const [key, r] of entries) {
    if (r.section && r.section !== section) { section = r.section; nav += `<div class="section">${esc(section)}</div>`; }
    nav += `<a href="/app/${pathOf(key)}" data-route="${key}" data-link>${icon(r.icon)}<span>${esc(r.title)}</span>
      ${r.count ? `<span class="count" id="cnt-${key}" hidden></span>` : ""}</a>`;
  }
  $("#nav").innerHTML = nav;
  // Barre de navigation basse (téléphone)
  $("#bottom-nav").innerHTML = entries.map(([key, r]) => `<a href="/app/${pathOf(key)}" data-route="${key}" data-link>${icon(r.icon)}
    <span>${esc(r.title)}${r.count ? `<span class="bell-dot" id="bn-${key}" hidden></span>` : ""}</span></a>`).join("");
  $("#side-foot").innerHTML = "Couche batch + speed · modèle @champion<br>Données pseudonymisées (RGPD)";
  const initials = name.split(/\s+/).map((w) => w[0]).slice(0, 2).join("").toUpperCase();
  $("#user-chip").innerHTML = `<span class="avatar">${esc(initials)}</span><span class="who"><b>${esc(name)}</b><small>${esc(label(role))}</small></span>`;
  $("#shell").classList.toggle("client", role === "client");
}

// ------------------------------------------------------------------ session
async function start() {
  if (!session.get()) return showLogin(start);
  try { ctx.user = await api("/api/auth/me"); } catch { return showLogin(start); }
  $("#login").hidden = true;
  $("#shell").hidden = false;
  buildShell();
  connectStream(ctx);
  refreshCaseCount();
  ctx.refreshBell();
  if (ctx.user.role === "client") setInterval(ctx.refreshBell, 20000);
  const path = location.pathname.startsWith("/app/") ? location.pathname.slice(5) : "";
  render(resolve(path, ctx.user.role));
}

function logout() {
  session.clear();
  closeStream();
  location.href = "/";
}

// ------------------------------------------------------------------ événements globaux
document.addEventListener("click", (e) => { // liens internes : navigation sans rechargement
  const a = e.target.closest("a[data-link]");
  if (!a || !ctx.user) return;
  e.preventDefault();
  navigate(a.getAttribute("href").slice(5));
});
window.addEventListener("popstate", () => ctx.user && render(resolve(location.pathname.slice(5), ctx.user.role)));
document.addEventListener("keydown", (e) => { if (e.key === "Escape") { closeDrawer(); $("#modal").hidden = true; } });
$("#menu-btn").onclick = () => $("#sidebar").classList.toggle("open");
$("#drawer-backdrop").onclick = closeDrawer;
$("#user-chip").onclick = () => (ctx.user.role === "client" ? navigate("profile") : accountMenu(ctx));
if ("serviceWorker" in navigator) navigator.serviceWorker.register("/sw.js").catch(() => {});

start();
