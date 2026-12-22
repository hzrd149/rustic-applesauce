// The desktop window serves this module in place of the HTTP reader.
const { invoke } = window.__TAURI__.core;

// Use the same NIP-98 audience on every platform, including custom URL schemes.
export const origin = "https://tauri.localhost";

async function command(name, args) {
  try { return await invoke(name, args); }
  catch (message) { throw Error(message); }
}

export const profile = key => command("profile", { key });
export const fetchAvatar = key => command("avatar", { key });
export const challenge = () => command("challenge");
export const login = authorization => command("login", { authorization });
export const settings = settings => command("settings", { settings });
export const retry = () => command("retry");
export const logout = () => command("logout");
export const copyText = text => command("plugin:clipboard-manager|write_text", { text });

// Pull only after rendering the previous snapshot. Rust coalesces updates
// while the WebView is busy, so IPC never queues a backlog of full feeds.
export function subscribe(next, error) {
  let token, timer, closed = false;

  function release() {
    if (token === undefined) return;
    // Navigation may have already dropped this reader in Rust.
    invoke("unsubscribe", { token }).catch(() => {});
    token = undefined;
  }

  async function pull() {
    while (!closed) {
      let snapshot;
      try {
        token ??= await invoke("subscribe");
        if (closed) return release();
        snapshot = await invoke("next_snapshot", { token });
      } catch {
        if (closed) return;
        release();
        error();
        timer = setTimeout(pull, 1_000);
        return;
      }
      if (!closed) next(JSON.parse(snapshot));
    }
  }

  function close() {
    closed = true;
    clearTimeout(timer);
    release();
    window.removeEventListener("pagehide", close);
  }

  window.addEventListener("pagehide", close);
  pull();
  return close;
}
