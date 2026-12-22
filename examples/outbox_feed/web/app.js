import { icon } from "./icons.js";
import { el, button, avatar, clearAvatars, networkPanel, followingPanel, noteCard, personRow, hasMedia, relative } from "./view.js";
import { accountPanel, settingsPanel, notePanel, personPanel, relayPanel, photoPanel, aboutPanel } from "./panels.js";

const $ = selector => document.querySelector(selector);
const dialog = $("#dialog");
const query = $("#query");
const narrow = matchMedia("(max-width: 840px)");
const titles = { feed: "Following", people: "People", saved: "Saved", relays: "Relay network" };
const filters = {
  all: () => true,
  originals: note => !note.reply,
  replies: note => note.reply,
  media: hasMedia,
};
let state, page, offline = false, filter = "all";
let people = new Map(), saved = new Map();
let networkVersion;
let readThrough = 0;
let toastTimer;

for (const node of document.querySelectorAll("[data-icon]")) node.replaceWith(icon(node.dataset.icon));

function toast(message) {
  const box = $("#toast");
  box.textContent = message;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { box.textContent = ""; }, 2400);
}

function read(key, fallback) {
  try { return JSON.parse(localStorage.getItem(key)) ?? fallback; }
  catch { return fallback; }
}

function persist(key, value) {
  try { localStorage.setItem(key, JSON.stringify(value)); }
  catch { toast("Changes will only last for this session."); }
}

function theme(dark) {
  document.documentElement.dataset.theme = dark ? "dark" : "light";
  $("#theme").replaceChildren(icon(dark ? "sun" : "moon"));
}

theme(read("dark", matchMedia("(prefers-color-scheme: dark)").matches));

function toggleSaved(id) {
  if (saved.has(id)) {
    saved.delete(id);
    toast("Removed from saved");
  } else {
    if (saved.size >= 100) return toast("Remove a saved note to make room.");
    const note = state.feed.notes.find(n => n.id === id);
    saved.set(id, { note, author: people.get(note.pubkey) });
    toast("Note saved");
  }
  persist(savedKey(state), [...saved]);
  renderItems();
}

function savedKey(state) {
  return "saved:" + (state.demo ? "sample" : state.pubkey);
}

function matches(person, term) {
  return [person.name, person.npub, person.pubkey].some(text => text.toLowerCase().includes(term));
}

// Preserve mounted portraits and focused controls across live updates.
function reconcile(list, rows) {
  for (let index = 0; index < rows.length; index++) {
    if (list.children[index] !== rows[index]) list.insertBefore(rows[index], list.children[index] || null);
  }
  while (list.children.length > rows.length) list.lastChild.remove();
}

function renderItems() {
  if (!state) return;
  const { feed, settings } = state;
  const term = query.value.trim().toLowerCase();
  const list = $("#items");
  const isFeed = page === "feed";
  const isPeople = page === "people";
  $("#more").replaceChildren();
  $("#new").replaceChildren();
  if (isPeople) {
    const previous = new Map([...list.children].map(node => [node.dataset.value, node]));
    const rows = feed.people.filter(person => matches(person, term)).map(person => {
      const current = previous.get(person.pubkey);
      const version = JSON.stringify([person.name, person.picture]);
      if (current?.version === version) return current;
      const row = personRow(person, state);
      row.version = version;
      return row;
    });
    reconcile(list, rows);
  } else {
    const notes = page === "saved" ? [...saved.values()].reverse().map(entry => entry.note) : feed.notes;
    const previous = new Map([...list.children].map(node => [node.dataset.id, node]));
    const focused = document.activeElement;
    const focusedNote = focused.closest("article");
    const articles = [];
    let incoming = 0;
    for (const note of notes) {
      const author = people.get(note.pubkey);
      if (!author || !filters[filter](note)) continue;
      if (!matches(author, term) && !note.content.toLowerCase().includes(term)) continue;
      if (isFeed && readThrough && note.created_at > readThrough) {
        incoming++;
        continue;
      }
      const existing = previous.get(note.id);
      const key = JSON.stringify([author, note.relays, saved.has(note.id)]);
      const card = existing?.version === key ? existing : noteCard(note, author, state, saved.has(note.id));
      card.version = key;
      articles.push(card);
    }
    if (incoming) {
      const label = incoming + (incoming === 1 ? " new note" : " new notes");
      $("#new").append(button("new", label, null, icon("up"), label));
    }
    reconcile(list, articles);
    if (focusedNote && !focused.isConnected) {
      const card = articles.find(item => item.dataset.id === focusedNote.dataset.id);
      (card?.querySelector('[data-action="' + focused.dataset.action + '"]') || $("#title")).focus({ preventScroll: true });
    }
    if (isFeed && !feed.loading && feed.people.length && !feed.error) {
      const days = settings.days;
      const more = days < 7 && feed.notes.length < 250;
      const label = feed.notes.length >= 250 ? "Latest 250 notes" : "Last 7 days";
      $("#more").append(more ? button("more", "Load older notes", null, "Load older notes", icon("down")) : label);
    }
  }
  if (!list.childElementCount && !feed.loading && !feed.error) {
    const text = term || filter !== "all" ? "No matches. Try another filter."
      : page === "saved" ? "Save a note with the bookmark button to read it here."
      : isPeople ? "This profile follows no one." : "No notes yet. Try changing the relay selection.";
    list.append(el("p", "card empty", text));
  }
}

function render() {
  const { demo, feed, settings } = state;
  const { owner, people: follows, total_follows: total } = feed;
  const live = $("#live");
  live.disabled = offline || !follows.length;
  const label = offline || feed.error ? "Offline" : !follows.length ? "Idle" : settings.live ? "Live" : "Paused";
  live.setAttribute("aria-label", label + " · " + (settings.live ? "Pause live updates" : "Resume live updates"));
  live.title = live.getAttribute("aria-label");
  live.classList.toggle("running", settings.live && !live.disabled && !feed.error);
  live.replaceChildren(el("span", "led"), label, icon(settings.live ? "pause" : "play"));
  const description = state.access === "remote" ? "Remote signer" : "Read only";
  $("#account").replaceChildren(el("span", "visuallyHidden", "Account"), avatar(owner, demo), el("span", "identity",
    el("strong", "", owner.name || "Your feed"), el("span", "", description)), icon("down"));
  renderSidebar();
  const status = $("#status");
  status.classList.toggle("problem", offline || !!feed.error);
  status.textContent = offline ? "Connection lost. Trying again…" : feed.error ||
    (feed.loading && !feed.notes.length ? "Looking up follows and write relays…" :
      total > follows.length ? "Showing the first " + follows.length + " of " + total + " follows." : "");
  if (feed.failed_lookups && !feed.error && !offline) {
    status.append(" Some profiles could not be loaded (" + feed.failed_lookups + "). Using fallback relays where available.");
  }
  if (feed.error && !offline) status.append(button("retry", "Retry", null, "Retry"));
  renderItems();
}

function renderSidebar() {
  // New notes rarely change the map. Leave it and its focused controls alone.
  const { owner, people, relays } = state.feed;
  const full = page === "relays";
  const version = JSON.stringify([owner, people, relays, full]);
  if (networkVersion === version) return;
  networkVersion = version;
  $("#network").replaceChildren(...networkPanel(state, full));
  $("#follows").replaceChildren(...followingPanel(state));
}

function navigate() {
  const hash = location.hash.slice(1);
  if (hash === "content" && page) return;
  page = Object.hasOwn(titles, hash) ? hash : "feed";
  if (page === "relays" && !narrow.matches) page = "feed";
  document.body.dataset.page = page;
  for (const link of document.querySelectorAll("nav a")) {
    if (link.dataset.page === page) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  $("#title").textContent = titles[page];
  $(".toolbar").hidden = page === "people" || page === "relays";
  $("#live").hidden = page !== "feed";
  query.value = "";
  $("#searchBox").hidden = true;
  selectFilter("all");
  if (state) renderSidebar();
  window.scrollTo(0, 0);
}

function selectFilter(value) {
  filter = value;
  for (const item of document.querySelectorAll("[data-filter]")) {
    item.setAttribute("aria-pressed", item.dataset.filter === filter);
  }
  readThrough = state?.feed.notes[0]?.created_at || 0;
  renderItems();
}

function search(term) {
  if (term !== null && (page === "relays" || (term && page !== "feed"))) {
    history.pushState(null, "", "#feed");
    navigate();
  }
  query.value = term || "";
  $("#searchBox").hidden = term === null;
  if (term !== null) {
    window.scrollTo(0, 0);
    query.focus();
    if (term) selectFilter("all");
  }
  renderItems();
}

async function post(endpoint, data) {
  const response = await fetch("/api/" + endpoint, {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data),
  });
  if (!response.ok) throw Error(await response.text() || "Could not update the feed.");
}

function update(fields) {
  return post("settings", { ...state.settings, ...fields });
}

dialog.addEventListener("submit", async event => {
  event.preventDefault();
  const form = event.target;
  const data = new FormData(form);
  const submit = form.querySelector(".submit");
  submit.disabled = true;
  try {
    await update({
      max_connections: Number(data.get("max_connections")),
      max_per_author: Number(data.get("max_per_author")),
      fallbacks: data.getAll("fallbacks"),
    });
    dialog.close();
  } catch (error) {
    form.querySelector(".error").textContent = error.message;
  } finally { submit.disabled = false; }
});

const actions = {
  theme() {
    const dark = document.documentElement.dataset.theme !== "dark";
    persist("dark", dark);
    theme(dark);
  },
  about: aboutPanel,
  close: () => dialog.close(),
  account: () => accountPanel(state),
  settings: () => settingsPanel(state),
  relay: url => relayPanel(state, url),
  person: key => personPanel(state, people.get(key)),
  note: id => notePanel(state, saved.get(id)?.note || state.feed.notes.find(n => n.id === id)),
  photo: (_, node) => photoPanel(node.querySelector("img")),
  search: () => search(query.value),
  clear() { search(null); $("#searchButton").focus(); },
  tag(term) { dialog.close(); search(term); },
  new() { selectFilter(filter); window.scrollTo(0, 0); },
  save: toggleSaved,
  async copy(text, node) {
    await navigator.clipboard.writeText(text);
    if (dialog.open) { node.replaceChildren("Copied", icon("copy")); }
    else toast("Note ID copied");
  },
  live: () => update({ live: !state.settings.live }),
  more: () => update({ days: state.settings.days === 1 ? 3 : 7 }),
  retry: () => post("retry", {}),
  async logout() {
    await post("logout", {});
    leaveFeed();
  },
};

document.addEventListener("click", async event => {
  if (event.target === dialog) dialog.close();
  const node = event.target.closest("button");
  if (!node) return;
  const { action, filter, value } = node.dataset;
  if (filter) return selectFilter(filter);
  if (!action || !state) return;
  try {
    if (["live", "more", "logout", "retry"].includes(action)) node.disabled = true;
    await actions[action](value, node);
  } catch (error) {
    toast(error.message);
  } finally { node.disabled = false; }
});

document.addEventListener("keydown", event => {
  if (dialog.open) return;
  if (event.key === "Escape" && !$("#searchBox").hidden) actions.clear();
  if ((event.key === "/" && event.target !== query) || ((event.metaKey || event.ctrlKey) && event.key === "k")) {
    event.preventDefault();
    actions.search();
  }
});

query.oninput = renderItems;
window.onhashchange = navigate;
narrow.onchange = () => {
  if (location.hash === "#relays") navigate();
};
navigate();
setInterval(() => {
  for (const time of document.querySelectorAll("time")) time.textContent = relative(Number(time.dataset.time));
}, 30_000);

// The browser only consumes snapshots. Discovery, history and live subscriptions
// all run in Rust and end when the last EventSource goes away.
const stream = new EventSource("/api/events");
let leaving = false;
function leaveFeed() {
  // The logout response and the signed-out snapshot can arrive in either order.
  if (leaving) return;
  leaving = true;
  stream.close();
  clearAvatars();
  location.replace("/");
}
stream.onmessage = event => {
  const next = JSON.parse(event.data);
  if (!next) return leaveFeed();
  const switched = state && savedKey(state) !== savedKey(next);
  if (!state || switched) {
    saved = new Map(read(savedKey(next), []));
    readThrough = 0;
  }
  offline = false;
  state = next;
  state.feed.relays.sort((a, b) => b.authors.length - a.authors.length);
  // Saved notes can outlive a follow or the server's visible time window.
  people = new Map();
  for (const { author } of saved.values()) people.set(author.pubkey, author);
  for (const person of state.feed.people) people.set(person.pubkey, person);
  if (switched) {
    clearAvatars();
    networkVersion = null;
    $("#items").replaceChildren();
    dialog.close();
    history.replaceState(null, "", "#feed");
    navigate();
  }
  if (!readThrough && !state.feed.loading) readThrough = state.feed.notes[0]?.created_at || 0;
  render();
};
stream.onerror = () => {
  offline = true;
  if (state) render();
  else $("#status").textContent = "Couldn’t reach the reader. Trying again…";
};
