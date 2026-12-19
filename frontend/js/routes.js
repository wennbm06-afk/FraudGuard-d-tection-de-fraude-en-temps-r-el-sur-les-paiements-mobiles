// Table de routage : chaque écran, les rôles qui y ont accès et sa section dans le menu.
// Ajouter un écran = écrire sa page dans pages/ puis l'enregistrer ici.
import * as adminAudit from "./pages/admin/audit.js";
import * as adminRules from "./pages/admin/rules.js";
import * as adminSupervision from "./pages/admin/supervision.js";
import * as adminUsers from "./pages/admin/users.js";
import * as clientAlerts from "./pages/client/alerts.js";
import * as clientBills from "./pages/client/bills.js";
import * as clientHistory from "./pages/client/history.js";
import * as clientHome from "./pages/client/home.js";
import * as clientPay from "./pages/client/pay.js";
import * as clientProfile from "./pages/client/profile.js";
import * as analysis from "./pages/staff/analysis.js";
import * as cases from "./pages/staff/cases.js";
import * as dashboard from "./pages/staff/dashboard.js";
import * as history from "./pages/staff/history.js";
import * as model from "./pages/staff/model.js";
import * as report from "./pages/staff/report.js";
import * as risky from "./pages/staff/risky-accounts.js";
import * as simulator from "./pages/staff/simulator.js";
import * as watchlists from "./pages/staff/watchlists.js";

const STAFF = ["admin", "analyst"];
const ADMIN = ["admin"];
const CLIENT = ["client"];

/**
 * clé -> { title, icon, roles, view(élément, ctx), section (menu), path (URL si différente), count (pastille) }
 * L'ordre détermine l'ordre du menu.
 */
export const ROUTES = {
  // Équipe risque : pilotage
  dashboard: { title: "Tableau de bord", icon: "dashboard", roles: STAFF, view: dashboard.dashboard, section: "Pilotage" },
  cases: { title: "Dossiers d'enquête", icon: "cases", roles: STAFF, view: cases.cases, section: "Pilotage", count: true },
  history: { title: "Historique des transactions", icon: "history", roles: STAFF, view: history.history, section: "Pilotage" },
  risky: { title: "Comptes à risque", icon: "risk", roles: STAFF, view: risky.riskyAccounts, section: "Pilotage" },
  watchlists: { title: "Listes noire / blanche", icon: "list", roles: STAFF, view: watchlists.watchlists, section: "Pilotage" },
  // Équipe risque : analyse
  analysis: { title: "Analyse OLAP", icon: "cube", roles: STAFF, view: analysis.analysis, section: "Analyse" },
  model: { title: "Modèle ML", icon: "model", roles: STAFF, view: model.model, section: "Analyse" },
  simulator: { title: "Simulateur", icon: "sim", roles: STAFF, view: simulator.simulator, section: "Analyse" },
  report: { title: "Rapport d'activité", icon: "report", roles: STAFF, view: report.report, section: "Analyse" },
  // Administration
  rules: { title: "Règles métier", icon: "rules", roles: ADMIN, view: adminRules.rules, section: "Administration" },
  users: { title: "Utilisateurs", icon: "users", roles: ADMIN, view: adminUsers.users, section: "Administration" },
  audit: { title: "Journal d'audit", icon: "audit", roles: ADMIN, view: adminAudit.audit, section: "Administration" },
  supervision: { title: "Supervision", icon: "system", roles: ADMIN, view: adminSupervision.supervision, section: "Administration" },
  // Client (application mobile)
  home: { title: "Accueil", icon: "home", roles: CLIENT, view: clientHome.home },
  pay: { title: "Payer", icon: "pay", roles: CLIENT, view: clientPay.pay },
  bills: { title: "Factures", icon: "bill", roles: CLIENT, view: clientBills.bills },
  myhistory: { title: "Historique", icon: "history", roles: CLIENT, view: clientHistory.history, path: "history" },
  notifications: { title: "Alertes", icon: "bell", roles: CLIENT, view: clientAlerts.alerts, count: true },
  profile: { title: "Profil", icon: "profile", roles: CLIENT, view: clientProfile.profile },
};

export const pathOf = (key) => ROUTES[key].path || key;

export function routesFor(role) {
  return Object.entries(ROUTES).filter(([, r]) => r.roles.includes(role));
}

/** Route correspondant à un chemin d'URL pour ce rôle (écran d'accueil du rôle par défaut). */
export function resolve(path, role) {
  const key = Object.keys(ROUTES).find((k) => pathOf(k) === path && ROUTES[k].roles.includes(role));
  return key || (role === "client" ? "home" : "dashboard");
}
