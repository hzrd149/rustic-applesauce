import { icon } from "./icons.js";
import { el, button, avatar, personRow, relayRow, relayInfo } from "./view.js";

const dialog = document.querySelector("#dialog");
const panel = document.querySelector("#panel");

function show(title, ...children) {
  const heading = el("h2", "", title);
  heading.id = "dialogTitle";
  panel.replaceChildren(heading, ...children);
  dialog.classList.remove("lightbox");
  if (!dialog.open) dialog.showModal();
  dialog.scrollTop = 0;
  dialog.querySelector("input, .close").focus();
}

function form(name, submit, ...fields) {
  const error = el("p", "error");
  error.setAttribute("role", "alert");
  const box = el("form", "", ...fields, error, el("button", "submit", submit));
  box.id = name;
  return box;
}

export function accountPanel({ demo, feed }) {
  const input = el("input");
  input.name = "key";
  input.type = "text";
  input.required = true;
  input.autocomplete = "off";
  input.spellcheck = false;
  input.placeholder = "npub1…, nprofile1… or hex";
  input.maxLength = 4096;
  const label = demo ? "Restart sample feed" : "Open sample feed";
  const sample = button("sample", label, null, icon("home"), label);
  sample.className = "secondary";
  show("Choose a feed",
    el("p", "", "You’re reading ", el("strong", "", feed.owner.name || "a public profile"),
      demo ? "’s sample feed from five local relays." : "’s feed from public relays."),
    form("profile", "Open public feed",
      el("label", "", "Public key", input),
      el("small", "", "This looks up public follows and notes on Nostr. Never enter a private key. All open tabs share the same feed.")),
    sample);
  input.focus();
}

export function settingsPanel(state) {
  const { allowed, settings } = state;
  function range(name, label, max) {
    const input = el("input");
    const count = el("span", "rangeValue", String(settings[name]));
    count.setAttribute("aria-hidden", "true");
    input.name = name;
    input.type = "range";
    input.min = 1;
    input.max = max;
    input.value = settings[name];
    input.oninput = () => { count.textContent = input.value; };
    return el("label", "", el("span", "cardTitle", label, count), input);
  }
  const fallback = el("fieldset", "", el("legend", "", "Fallback relays"),
    el("small", "", "Use these when someone has no available write relay."));
  for (const url of allowed) {
    const box = el("input");
    box.name = "fallbacks";
    box.type = "checkbox";
    box.value = url;
    box.checked = settings.fallbacks.includes(url);
    fallback.append(el("label", "", box, relayInfo(state, url).name));
  }
  show("Relay settings",
    el("p", "", "Choose how many outboxes to read. More relays can improve coverage but open more connections."),
    form("settings", "Apply settings",
      range("max_connections", "Connection limit", allowed.length),
      range("max_per_author", "Relays per person", 4), fallback));
}

function identifier(value) {
  return button("copy", "Copy " + value, value, el("span", "mono", value), icon("copy"));
}

function routesFor(state, urls) {
  const rows = urls.map(url => {
    const route = state.feed.relays.find(item => item.url === url);
    return route ? relayRow(state, route) : identifier(url);
  });
  return el("div", "routes", ...rows);
}

export function personPanel(state, person) {
  const selected = state.feed.relays.filter(route => route.authors.includes(person.pubkey));
  const search = button("tag", "View notes by this person", person.npub, "View notes", icon("arrow"));
  search.className = "secondary";
  show(person.name,
    avatar(person, state.demo), el("p", "", person.about), identifier(person.npub),
    el("h3", "", "Selected relays"),
    selected.length ? routesFor(state, selected.map(route => route.url)) :
      el("p", "", "No relay is selected for this person."),
    el("small", "", person.outboxes.length
      ? "Published write relays · " + person.outboxes.map(url => relayInfo(state, url).name).join(", ")
      : "No published write relays found. Fallbacks can provide coverage."),
    search);
}

export function relayPanel(state, url) {
  const route = state.feed.relays.find(item => item.url === url);
  const people = state.feed.people.filter(p => route?.authors.includes(p.pubkey));
  const status = !route ? "Outside the current selection" : route.unhealthy
    ? "Unhealthy" : route.connected ? "Connected" : "Idle";
  const warning = route?.partial
    ? "History may be incomplete. More notes shared a timestamp than fit in one relay response." : "";
  show(relayInfo(state, url).name, identifier(url),
    el("p", "", status, " · ", String(route?.requests || 0), route?.requests === 1 ? " open request" : " open requests",
      state.settings.fallbacks.includes(url) ? " · Fallback" : ""),
    el("p", "", warning),
    el("h3", "", "Following on this relay · " + people.length),
    ...people.map(p => personRow(p, state)));
}

export function notePanel(state, note) {
  show("Note details", el("p", "", new Date(note.created_at * 1000).toLocaleString()),
    el("h3", "", "Event ID"), identifier(note.id),
    el("h3", "", "Delivered by"), routesFor(state, note.relays));
}

export function photoPanel(image) {
  show(image.alt, image.cloneNode());
  dialog.classList.add("lightbox");
}

export function aboutPanel() {
  const source = el("a", "", "Read the Applesauce example", icon("arrow"));
  source.href = "https://github.com/hzrd149/applesauce/blob/40060f5bc374c90fc6cba60fed01029f4f24b78a/apps/examples/src/examples/outbox/social-feed.tsx";
  source.target = "_blank";
  source.rel = "noopener noreferrer";
  show("About Outbox",
    el("p", "", "The feed reads your follows, looks up where each person publishes and selects relays to cover as many people as it can."),
    el("p", "", "Rustic Applesauce uses that selection for history and live notes. Choose a relay to see who it covers, or a note to see where it came from."),
    el("p", "", "The sample uses fictional people and five local WebSocket relays. Public feeds read up to 300 follows and show the latest 250 notes. Saved notes stay in this browser."),
    source);
}
