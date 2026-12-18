// Catalogue des règles métier (code -> libellé, action), chargé une seule fois puis mis en cache.
import { api } from "../../lib/api.js";

let catalog = null;

export async function ruleCatalog() {
  if (!catalog) {
    try { catalog = Object.fromEntries((await api("/api/model")).default_rules.map((r) => [r.code, r])); }
    catch { catalog = {}; }
  }
  return catalog;
}
