// Notifications push (Web Push) : abonnement de l'appareil auprès du service push du navigateur
// avec la clé publique VAPID du serveur, puis enregistrement de l'abonnement dans l'API.
// Sur iPhone/iPad (iOS 16.4+), il faut d'abord installer l'application sur l'écran d'accueil.
import { api } from "./api.js";

const toKey = (s) => {
  const b64 = s.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((s.length + 3) % 4);
  return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
};

const withTimeout = (promise, ms, message) => Promise.race([
  promise, new Promise((_, reject) => { setTimeout(() => reject(new Error(message)), ms); }),
]);

export const pushSupported =() => "serviceWorker" in navigator && "PushManager" in window && "Notification" in window;

async function currentSubscription() {
  const reg = await navigator.serviceWorker.ready;
  return reg.pushManager.getSubscription();
}

/** État : { supported, configured (clé côté serveur), subscribed, permission }. */
export async function pushState() {
  if (!pushSupported()) return { supported: false };
  const { enabled } = await api("/api/push/key");
  const sub = enabled ? await currentSubscription() : null;
  return { supported: true, configured: enabled, subscribed: !!sub, permission: Notification.permission };
}

/** Demande l'autorisation, abonne l'appareil et l'enregistre côté serveur. */
export async function enablePush() {
  const permission = await Notification.requestPermission();
  if (permission !== "granted") throw new Error("Notifications refusées dans le navigateur");
  const { enabled, public_key: key } = await api("/api/push/key");
  if (!enabled) throw new Error("Notifications push non configurées sur le serveur");
  const reg = await withTimeout(navigator.serviceWorker.ready, 10000, "Application pas encore prête : rechargez la page");
  let sub = await reg.pushManager.getSubscription();
  // Le service push du navigateur (FCM, Mozilla, Apple) peut ne jamais répondre (réseau filtré,
  // services Google désactivés) : sans délai, le bouton resterait bloqué sans message.
  if (!sub) {
    sub = await withTimeout(
      reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: toKey(key) }),
      20000, "Le service de notifications du navigateur ne répond pas : réessayez plus tard",
    );
  }
  await api("/api/push/subscribe", { method: "POST", body: sub.toJSON() });
}

/** Désabonne l'appareil (navigateur et serveur). */
export async function disablePush() {
  const sub = await currentSubscription();
  if (!sub) return;
  await api("/api/push/unsubscribe", { method: "POST", body: { endpoint: sub.endpoint } }).catch(() => {});
  await sub.unsubscribe();
}
