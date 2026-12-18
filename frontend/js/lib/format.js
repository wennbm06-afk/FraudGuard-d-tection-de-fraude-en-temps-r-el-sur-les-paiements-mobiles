// Formatage à la française (nombres, montants en MAD, dates) et libellés métier.

const fmtInt = new Intl.NumberFormat("fr-FR");
const fmtMad = new Intl.NumberFormat("fr-FR", { maximumFractionDigits: 2, minimumFractionDigits: 2 });
const fmtPct = new Intl.NumberFormat("fr-FR", { style: "percent", maximumFractionDigits: 1 });

export const int = (v) => (v == null ? "–" : fmtInt.format(v));
export const mad = (v) => (v == null ? "–" : `${fmtMad.format(v)} MAD`);
export const pct = (v) => (v == null ? "–" : fmtPct.format(v));
export const dt = (ts) => (ts ? new Date(ts).toLocaleString("fr-FR", { dateStyle: "short", timeStyle: "medium" }) : "–");
export const day = (ts) => (ts ? new Date(ts).toLocaleDateString("fr-FR", { weekday: "long", day: "numeric", month: "long" }) : "");
export const time = (ts) => (ts ? new Date(ts).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" }) : "");
export const short = (s, n = 12) => (s ? `${String(s).slice(0, n)}…` : "–");

/** Libellés français des codes renvoyés par l'API (décisions, statuts, rôles, types…). */
export const LABELS = {
  APPROVE: "Acceptée", REVIEW: "À vérifier", BLOCK: "Bloquée",
  NEW: "Nouveau", IN_PROGRESS: "En cours", CONFIRMED_FRAUD: "Fraude confirmée", FALSE_POSITIVE: "Faux positif",
  HIGH: "Haute", MEDIUM: "Moyenne", LOW: "Basse", admin: "Administrateur", analyst: "Analyste", client: "Client",
  speed: "Temps réel", batch: "Batch", ACTIVE: "Actif", BLOCKED: "Bloqué", CLOSED: "Clôturé",
  PAYMENT: "Paiement", TRANSFER: "Virement", CASH_OUT: "Retrait", CASH_IN: "Dépôt", DEBIT: "Débit",
};
export const label = (v) => LABELS[v] ?? v ?? "–";
