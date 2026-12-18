// Service worker (PWA) : stratégie « réseau d'abord, cache en secours » pour l'interface ;
// les appels /api/ ne sont jamais mis en cache (données toujours fraîches).
const CACHE = "fraudguard-v4";
// Pré-chargé à l'installation ; les autres modules sont mis en cache au premier affichage.
const SHELL = [
  "/", "/manifest.webmanifest", "/static/assets/icon.svg", "/static/js/main.js",
  ...["base", "layout", "components", "mobile", "print"].map((n) => `/static/css/${n}.css`),
];

self.addEventListener("install", (e) => {
  e.waitUntil(caches.open(CACHE).then((c) => c.addAll(SHELL)).then(() => self.skipWaiting()));
});

self.addEventListener("activate", (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k))))
      .then(() => self.clients.claim()),
  );
});

self.addEventListener("fetch", (e) => {
  const url = new URL(e.request.url);
  if (e.request.method !== "GET" || url.pathname.startsWith("/api/")) return; // données : réseau uniquement
  const shellRequest = url.pathname.startsWith("/app/") ? new Request("/") : e.request;
  e.respondWith(
    fetch(e.request)
      .then((res) => {
        const copy = res.clone();
        caches.open(CACHE).then((c) => c.put(shellRequest, copy));
        return res;
      })
      .catch(() => caches.match(shellRequest)),
  );
});
