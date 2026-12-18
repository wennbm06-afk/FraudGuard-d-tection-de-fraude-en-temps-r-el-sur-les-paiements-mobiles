// Accès au backend : session (jeton signé) et appels REST en JSON.

const KEY = "fraudguard.session";

export const session = {
  get() { try { return JSON.parse(localStorage.getItem(KEY)); } catch { return null; } },
  set(s) { try { localStorage.setItem(KEY, JSON.stringify(s)); } catch { /* navigation privée */ } },
  clear() { try { localStorage.removeItem(KEY); } catch { /* ignoré */ } },
};

/**
 * Appelle l'API avec le jeton de session.
 * - 401 (jeton expiré ou absent) : retour à l'écran de connexion ;
 * - autre erreur : exception portant le message du serveur et le code HTTP (err.status).
 */
export async function api(path, { method = "GET", body, query } = {}) {
  const url = new URL(path, location.origin);
  Object.entries(query || {}).forEach(([k, v]) => { if (v !== "" && v != null) url.searchParams.set(k, v); });
  const s = session.get();
  const res = await fetch(url, {
    method,
    headers: { "Content-Type": "application/json", ...(s ? { Authorization: `Bearer ${s.token}` } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (res.status === 401 && !path.endsWith("/login")) {
    session.clear();
    location.href = "/";
    throw new Error("Session expirée");
  }
  const data = res.headers.get("content-type")?.includes("json") ? await res.json() : null;
  if (!res.ok) {
    const detail = Array.isArray(data?.detail) ? data.detail.map((d) => d.msg).join(", ") : data?.detail;
    const err = new Error(detail || `${res.status} ${res.statusText}`);
    err.status = res.status;
    throw err;
  }
  return data;
}
