import { icon } from "./icons.js";
import { readonly, remote, RelayPool, encode } from "./sigport.mjs";

const $ = selector => document.querySelector(selector);
for (const node of document.querySelectorAll("[data-icon]")) node.replaceWith(icon(node.dataset.icon));
document.documentElement.dataset.theme = matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";

function message(text, error = false) {
  $("#message").textContent = text;
  $("#message").classList.toggle("error", error);
}

async function post(path, options = {}) {
  const response = await fetch("/api/" + path, { method: "POST", ...options });
  if (!response.ok) throw Error("Sign-in failed");
  return response.text();
}

$("#readonly").onsubmit = async event => {
  event.preventDefault();
  const key = $("#npub").value.trim().replace(/^nostr:/, "");
  // Sigport also accepts raw hex and NIP-05. Allow only an explicit public key
  // so an accidental paste of a secret never reaches the server or a relay.
  try {
    if (!/^npub1[a-z0-9]+$/.test(key)) throw Error();
    await readonly().view.actions[0].run({ values: { person: key } });
  } catch {
    $("#npub").value = "";
    $("#npub").focus();
    return message("Enter a valid public key starting with npub1.", true);
  }
  $("#readonly button").disabled = $("#remote").disabled = true;
  try {
    await post("profile", { headers: { "Content-Type": "application/json" }, body: JSON.stringify({ key }) });
    location.replace("/");
  } catch {
    $("#readonly button").disabled = $("#remote").disabled = false;
    message("Couldn’t open the feed. Check the local reader and try again.", true);
  }
};

function drawPairingCode(uri) {
  const { data, size } = encode(uri, { border: 4, ecc: "M" });
  const canvas = $("canvas");
  canvas.width = canvas.height = size;
  const pen = canvas.getContext("2d");
  data.forEach((row, y) => row.forEach((dark, x) => {
    if (dark) pen.fillRect(x, y, 1, 1);
  }));
}

async function proveIdentity(account, signal) {
  message("Approve the sign-in request in your signer.");
  const challenge = await post("challenge", { signal });
  const event = await account.signer.signEvent({
    kind: 27235,
    created_at: Math.floor(Date.now() / 1000),
    content: "",
    tags: [["u", location.origin + "/api/login"], ["method", "POST"], ["challenge", challenge]],
  });
  signal.throwIfAborted();
  if (event.pubkey !== account.pubkey) throw Error("Unexpected signer");
  const authorization = "Nostr " + btoa(JSON.stringify(event));
  await post("login", { signal, headers: { Authorization: authorization } });
}

let attempt;
function stopPairing() {
  attempt?.abort();
  attempt = undefined;
  $("#code").value = "";
  $("#pair").hidden = true;
  $("canvas").width = 0;
  $("#copy").onclick = null;
}

function back() {
  stopPairing();
  $("#start").hidden = false;
  $("#pairing").hidden = true;
  $("#remote").focus();
  message("");
}

async function connect(code) {
  stopPairing();
  $("#start").hidden = true;
  $("#pairing").hidden = false;
  $("#back").focus();
  $("#bunker").hidden = Boolean(code);
  message("Connecting to your signer…");

  // Give each pairing its own relay pool. Sigport's NIP-46 client key only
  // transports encrypted messages. The remote signer proves the user's key.
  attempt = new AbortController();
  const { signal } = attempt;
  const pool = new RelayPool();
  const view = remote({ pool, kinds: [27235], apps: false }).view({ name: "Outbox", url: location.origin });
  let account;
  const timer = setTimeout(() => {
    back();
    message("Pairing timed out. Connect again to get a new code.", true);
  }, 180_000);
  signal.addEventListener("abort", () => {
    clearTimeout(timer);
    // Cancel a pending sign_event immediately, including while the phone
    // is still showing its approval prompt.
    void account?.signer.close();
    pool.close();
  });
  try {
    if (code) {
      account = await view.actions[0].run({ values: { code } });
    } else {
      const pairing = await view.pairing.start({ signal });
      signal.throwIfAborted();
      drawPairingCode(pairing.uri);
      $("#pair").hidden = false;
      $("#copy").onclick = async () => {
        try {
          await navigator.clipboard.writeText(pairing.uri);
          message("Pairing link copied. Only share it with your signer.");
        } catch { message("Couldn’t copy the link. Scan the code instead.", true); }
      };
      message("");
      account = await pairing.account;
    }
    signal.throwIfAborted();
    $("#pair").hidden = $("#bunker").hidden = true;
    await proveIdentity(account, signal);
    stopPairing();
    location.replace("/");
  } catch {
    if (!signal.aborted) {
      back();
      message("Sign-in didn’t finish. Check your signer and try again.", true);
    }
    // The adapter can finish connecting after the user has gone back.
    await account?.signer.close();
  }
}

$("#bunker").onsubmit = event => {
  event.preventDefault();
  const code = $("#code").value.trim();
  $("#code").value = "";
  const url = URL.parse(code);
  const relays = url?.searchParams.getAll("relay");
  if (!/^bunker:\/\/[a-f0-9]{64}\?/i.test(code) || !relays?.length || relays.length > 5 ||
      !relays.every(relay => URL.parse(relay)?.protocol === "wss:")) {
    return message("Use a bunker:// link with a secure wss:// relay.", true);
  }
  connect(code);
};

$("#remote").onclick = () => connect();
$("#back").onclick = back;
window.addEventListener("pagehide", stopPairing);
