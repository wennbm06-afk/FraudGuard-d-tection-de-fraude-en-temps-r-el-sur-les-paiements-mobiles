// Passkeys (WebAuthn) : conversion des options JSON du serveur (base64url) en objets binaires
// attendus par le navigateur, et sérialisation de la réponse (signature) pour l'API.
// La biométrie reste sur l'appareil : seule une signature du défi est envoyée au serveur.

const toBuf = (s) => {
  const b64 = s.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((s.length + 3) % 4);
  return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0)).buffer;
};
const fromBuf = (buf) => btoa(String.fromCharCode(...new Uint8Array(buf)))
  .replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const descriptors = (list) => (list || []).map((c) => ({ ...c, id: toBuf(c.id) }));

/** Le navigateur gère-t-il les passkeys ? (HTTPS ou localhost obligatoire) */
export const passkeySupported = () => window.isSecureContext && !!window.PublicKeyCredential && !!navigator.credentials;

function serialize(cred) {
  if (typeof cred.toJSON === "function") return cred.toJSON(); // navigateurs récents
  const r = cred.response, out = {};
  for (const k of ["clientDataJSON", "attestationObject", "authenticatorData", "signature", "userHandle"]) {
    if (r[k]) out[k] = fromBuf(r[k]);
  }
  if (r.getTransports) out.transports = r.getTransports();
  return {
    id: cred.id, rawId: fromBuf(cred.rawId), type: cred.type, response: out,
    authenticatorAttachment: cred.authenticatorAttachment ?? undefined,
    clientExtensionResults: cred.getClientExtensionResults?.() ?? {},
  };
}

/** Crée une passkey (empreinte, Face ID, Windows Hello…) à partir des options du serveur. */
export async function createPasskey(options) {
  const publicKey = {
    ...options, challenge: toBuf(options.challenge),
    user: { ...options.user, id: toBuf(options.user.id) },
    excludeCredentials: descriptors(options.excludeCredentials),
  };
  return serialize(await navigator.credentials.create({ publicKey }));
}

/** Signe le défi du serveur avec une passkey de l'appareil (vérification biométrique). */
export async function usePasskey(options) {
  const publicKey = { ...options, challenge: toBuf(options.challenge), allowCredentials: descriptors(options.allowCredentials) };
  return serialize(await navigator.credentials.get({ publicKey }));
}

/** Message lisible pour les erreurs du navigateur (annulation, délai dépassé…). */
export function passkeyError(e) {
  if (e?.name === "NotAllowedError") return "Vérification annulée ou délai dépassé";
  if (e?.name === "InvalidStateError") return "Une passkey existe déjà sur cet appareil";
  if (e?.name === "SecurityError") return "Passkeys indisponibles sur cette adresse (utilisez HTTPS ou localhost)";
  return e?.message || "Erreur de passkey";
}

/** Nom lisible de l'appareil courant (affiché dans la liste des passkeys). */
export function deviceName() {
  const ua = navigator.userAgent;
  const os = /iPhone|iPad/.test(ua) ? "iPhone/iPad" : /Android/.test(ua) ? "Android" : /Mac/.test(ua) ? "Mac"
    : /Windows/.test(ua) ? "Windows" : /Linux/.test(ua) ? "Linux" : "Appareil";
  const browser = /Edg\//.test(ua) ? "Edge" : /Firefox\//.test(ua) ? "Firefox" : /Chrome\//.test(ua) ? "Chrome" : /Safari\//.test(ua) ? "Safari" : "";
  return browser ? `${os} · ${browser}` : os;
}
