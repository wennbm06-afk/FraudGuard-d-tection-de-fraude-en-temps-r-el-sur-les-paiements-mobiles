// Service worker (PWA) : stratégie « réseau d'abord, cache en secours » pour l'interface ;
// les appels /api/ ne sont jamais mis en cache (données toujours fraîches).
// Reçoit aussi les notifications push (Web Push), même application fermée.
const CACHE = "fraudguard-v12";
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

// ------------------------------------------------------------------ notifications push
// Charge utile chiffrée par le serveur (VAPID) : { title, body, url, tag }.
self.addEventListener("push", (e) => {
  let d = {};
  try { d = e.data ? e.data.json() : {}; } catch { d = { body: e.data?.text() }; }
  e.waitUntil(self.registration.showNotification(d.title || "FraudGuard", {
    body: d.body || "",
    icon: "/static/assets/icon-192.png",
    badge: "/static/assets/badge-96.png", // silhouette monochrome (barre d'état Android)
    tag: d.tag || undefined,
    data: { url: d.url || "/app/notifications" },
  }));
});

// Clic : réutilise un onglet ouvert de l'application, sinon en ouvre un.
self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  const url = new URL(e.notification.data?.url || "/", self.location.origin).href;
  e.waitUntil(self.clients.matchAll({ type: "window", includeUncontrolled: true }).then((wins) => {
    const win = wins.find((w) => w.url.startsWith(self.location.origin));
    return win ? win.focus().then((w) => w.navigate(url)) : self.clients.openWindow(url);
  }));
});
