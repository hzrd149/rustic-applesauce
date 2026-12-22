// The browser uses same-origin HTTP. The desktop app provides the same
// operations over Tauri IPC and reuses the rest of the interface.
export const origin = location.origin;

async function post(path, options) {
  const response = await fetch("/api/" + path, { method: "POST", ...options });
  const text = await response.text();
  if (!response.ok) throw Error(text || "Could not update the feed.");
  return text;
}

function json(data) {
  return { headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) };
}

export const profile = key => post("profile", json({ key }));
export const challenge = signal => post("challenge", { signal });
export const login = (authorization, signal) => post("login", { headers: { Authorization: authorization }, signal });
export const settings = value => post("settings", json(value));
export const retry = () => post("retry", json({}));
export const logout = () => post("logout", json({}));
export const copyText = text => navigator.clipboard.writeText(text);

export async function fetchAvatar(pubkey, signal) {
  const response = await fetch("/api/avatar/" + pubkey, { signal });
  return response.ok ? response.text() : null;
}

export function subscribe(next, error) {
  const stream = new EventSource("/api/events");
  stream.onmessage = event => next(JSON.parse(event.data));
  stream.onerror = error;
  return () => stream.close();
}
