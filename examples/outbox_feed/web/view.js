import { icon } from "./icons.js";

// Relay text is always a text node. Remote picture URLs never go into the DOM.
export function el(tag, className = "", ...content) {
  const node = document.createElement(tag);
  node.className = className;
  node.append(...content);
  return node;
}

export function button(action, label, value, ...content) {
  const node = el("button", "", ...content);
  node.type = "button";
  node.dataset.action = action;
  if (value != null) node.dataset.value = value;
  if (label) {
    node.setAttribute("aria-label", label);
    node.title = label;
  }
  return node;
}

export const shortKey = key => key.slice(0, 10) + "…" + key.slice(-5);

const graphemes = new Intl.Segmenter(undefined, { granularity: "grapheme" });

async function fetchAvatar(pubkey, signal) {
  const response = await fetch("/api/avatar/" + pubkey, { signal });
  return response.ok ? response.text() : null;
}

async function thumbnail(pubkey, signal) {
  const data = await fetchAvatar(pubkey, signal);
  if (!data?.startsWith("data:image/png;base64,")) return null;
  const image = new Image();
  image.alt = "";
  image.src = data;
  await image.decode();
  return image;
}

// Keep one in-flight or decoded portrait per profile version. Rows can be
// replaced as live notes arrive, so visibility belongs to each mounted face.
const portraits = new Map(), waiting = new Set();
let active = 0, session = new AbortController();
const visible = new IntersectionObserver(entries => {
  for (const { target, isIntersecting } of entries) {
    if (isIntersecting && target.isConnected) waiting.add(target);
    else waiting.delete(target);
  }
  drain();
});

function drain() {
  for (const face of waiting) {
    if (active === 6) break;
    waiting.delete(face);
    visible.unobserve(face);
    active++;
    face.load().finally(() => { active--; drain(); });
  }
}

customElements.define("outbox-avatar", class extends HTMLElement {
  connectedCallback() {
    if (this.firstElementChild) return;
    const cached = portraits.get(this.version);
    if (cached && !cached.retryAt) this.load();
    else visible.observe(this);
  }
  disconnectedCallback() {
    clearTimeout(this.retry);
    visible.unobserve(this);
    waiting.delete(this);
  }
  async load() {
    const { signal } = session;
    let entry = portraits.get(this.version);
    if (!entry || entry.retryAt <= Date.now()) {
      entry = { image: thumbnail(this.pubkey, signal).catch(() => null) };
    }
    portraits.delete(this.version);
    portraits.set(this.version, entry);
    if (portraits.size > 128) portraits.delete(portraits.keys().next().value);
    const image = await entry.image;
    if (!image) entry.retryAt ??= Date.now() + 60_000;
    if (signal.aborted || !this.isConnected) return;
    if (image) this.replaceChildren(image.cloneNode());
    // Rust caches misses for one minute. Retry only when visible.
    else this.retry = setTimeout(() => {
      if (!signal.aborted) visible.observe(this);
    }, entry.retryAt - Date.now());
  }
});

export function clearAvatars() {
  session.abort();
  session = new AbortController();
  visible.disconnect();
  waiting.clear();
  portraits.clear();
}

export function avatar(person, demo) {
  const name = person?.name?.trim() || "…";
  const pic = demo && /^https:\/\/media\.example\/(\d+)$/.exec(person?.picture);
  const initials = name.split(/\s+/, 2)
    .map(word => graphemes.segment(word).containing(0).segment)
    .join("").toUpperCase();
  const live = !demo && person?.picture && /^[a-f0-9]{64}$/.test(person.pubkey);
  const face = el(live ? "outbox-avatar" : "span", "avatar", pic ? "" : initials);
  if (live) {
    face.pubkey = person.pubkey;
    face.version = person.pubkey + person.picture;
  }
  if (pic) {
    face.classList.add("photo");
    face.style.backgroundPosition = (pic[1] % 4) * 100 / 3 + "% " + Math.floor(pic[1] / 4) * 100 / 3 + "%";
  } else {
    face.style.setProperty("--hue", parseInt(person?.pubkey?.slice(0, 4) || "0", 16) % 360);
  }
  face.setAttribute("aria-hidden", "true");
  return face;
}

const relayBrands = [
  ["Cedar", "tree", "#168365"],
  ["Harbor", "sail", "#3572db"],
  ["Summit", "summit", "#8851cf"],
  ["Grove", "leaf", "#e66d35"],
  ["Dawn", "dawn", "#cf4882"],
];

export function relayInfo(state, url) {
  // Saved sample notes can refer to a previous run's ephemeral port.
  const index = state.demo
    ? relayBrands.findIndex(([name]) => url.endsWith("/" + name.toLowerCase()))
    : state.allowed.indexOf(url);
  const [name, glyph, color] = relayBrands[Math.max(0, index) % relayBrands.length];
  return { name: state.demo ? name : url.replace(/^wss?:\/\//, "").replace(/\/$/, ""),
    glyph: state.demo ? glyph : "radio", color };
}

function relayBadge(state, url) {
  const { color, glyph } = relayInfo(state, url);
  const badge = el("span", "relayBadge", icon(glyph));
  badge.style.setProperty("--color", color);
  return badge;
}

export function personRow(person, state) {
  const name = el("span", "identity", el("strong", "", person.name),
    el("span", "mono", shortKey(person.npub)));
  const row = button("person", null, person.pubkey, el("span", "visuallyHidden", "View"),
    avatar(person, state.demo), name, icon("right"));
  row.className = "personRow";
  return row;
}

export function relayRow(state, route) {
  const { name, color } = relayInfo(state, route.url);
  const count = route.authors.length;
  const meter = el("span", "meter", el("span"));
  meter.style.setProperty("--color", color);
  meter.style.setProperty("--coverage", count / Math.max(state.feed.people.length, 1));
  const status = route.unhealthy ? "Unhealthy" : route.partial ? "Partial history" : route.connected ? "Connected" : "Idle";
  const dot = el("span", "led" + (route.unhealthy ? " offline" : route.partial ? " partial" : route.connected ? " online" : ""));
  const row = button("relay", null, route.url,
    relayBadge(state, route.url), el("strong", "", name), meter,
    el("span", "count", String(count)), dot,
    el("span", "visuallyHidden", (count === 1 ? "author" : "authors") + " · " + status));
  row.title = name + " · " + status;
  row.className = "relayRow";
  return row;
}

// Show a person once, on one of their actual routes. The list below counts
// every assignment, including redundant coverage on different relays.
export function network(state) {
  const { owner, people, relays } = state.feed;
  const routes = relays.filter(route => route.authors.length);
  const groups = routes.slice(0, 6).map(route => ({ route, people: [] }));
  const map = el("div", "map");
  const wires = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  wires.setAttribute("viewBox", "0 0 360 232");
  wires.setAttribute("aria-hidden", "true");
  map.append(wires);

  const center = [180, 116];
  function place(parent, node, [x, y]) {
    node.style.left = x / 360 * 100 + "%";
    node.style.top = y / 232 * 100 + "%";
    parent.append(node);
  }
  function edge([x, y], [u, v], color, style) {
    const path = document.createElementNS(wires.namespaceURI, "path");
    path.setAttribute("d", "M" + x + " " + y + " Q" + ((x + u) / 2 + (y - v) / 6) +
      " " + ((y + v) / 2 + (u - x) / 6) + " " + u + " " + v);
    path.setAttribute("stroke", color);
    path.setAttribute("class", style);
    wires.append(path);
  }
  for (const person of people) {
    const choices = groups.filter(g => g.route.authors.includes(person.pubkey));
    choices.sort((a, b) => a.people.length - b.people.length);
    choices[0]?.people.push(person);
  }
  const tau = 2 * Math.PI;
  const orbit = (a, rx, ry) => [180 + rx * Math.sin(a), 116 - ry * Math.cos(a)];
  groups.forEach(({ route, people }, index) => {
    const angle = tau * index / groups.length;
    const hub = orbit(angle, 92, 58);
    const { name, color } = relayInfo(state, route.url);
    edge(hub, center, color, route.requests && !route.unhealthy ? "active" : "");
    const cluster = el("div", "route");
    cluster.style.setProperty("--color", color);
    map.append(cluster);
    const node = button("relay", name, route.url, relayBadge(state, route.url));
    node.className = "hub";
    place(cluster, node, hub);
    const visible = people.slice(0, Math.min(12, Math.floor(16 / groups.length)));
    visible.forEach((person, i) => {
      const offset = (i - (visible.length - 1) / 2) * Math.min(.38, tau / groups.length / visible.length);
      const point = orbit(angle + offset, 147, 96);
      edge(point, hub, color, "spoke");
      const face = button("person", person.name, person.pubkey, avatar(person, state.demo));
      face.className = "satellite";
      place(cluster, face, point);
    });
  });
  const reader = button("account", "View account", null, avatar(owner, state.demo));
  reader.className = "reader";
  place(map, reader, center);
  if (routes.length > groups.length) map.append(el("span", "mapLabel", "Top 6"));
  return map;
}

export function networkPanel(state, full) {
  const routes = state.feed.relays;
  const online = routes.filter(r => r.connected).length;
  const requests = routes.reduce((total, route) => total + route.requests, 0);
  const covered = new Set(routes.flatMap(r => r.authors)).size;
  const tune = button("settings", "Relay settings", null, icon("settings"));
  tune.className = "icon";
  const heading = el("div", "cardTitle", el(full ? "h1" : "h2", "", "Relay network"), tune);
  const summary = el("div", "summary",
    el("span", "", el("b", "", String(online)), " connected"),
    el("span", "", el("b", "", String(requests)), requests === 1 ? " request" : " requests"),
    el("span", "", el("b", "", covered + "/" + state.feed.people.length), " covered"));
  return [heading, network(state), summary,
    el("div", "routes", ...routes.map(route => relayRow(state, route)))];
}

export function followingPanel(state) {
  const { people } = state.feed;
  const heading = el("div", "cardTitle", el("h2", "", "Following ", el("span", "number", String(people.length))));
  const link = el("a", "seeAll", "View all", icon("arrow"));
  link.href = "#people";
  heading.append(link);
  return [heading, ...people.slice(0, 3).map(p => personRow(p, state))];
}

const media = new Map([
  ["https://media.example/lake.webp", ["lake", "Alpenglow over a lake with a tiny red canoe"]],
  ["https://media.example/studio.webp", ["studio", "Two blue and orange prints drying in a sunlit studio"]],
]);

export function hasMedia(note) {
  return /https:\/\/\S+\.(?:png|jpe?g|gif|webp|avif)\b/i.test(note.content);
}

function body(note, demo) {
  const content = el("div", "noteBody");
  for (const part of note.content.split(/(https?:\/\/\S+|#[\p{Letter}\p{Number}_]+)/gu)) {
    if (demo && media.has(part)) {
      const [asset, description] = media.get(part);
      const image = el("img", "media");
      image.src = "/images/" + asset + ".webp";
      image.alt = description;
      image.loading = "lazy";
      content.append(button("photo", "Enlarge image", note.id, image));
    } else if (part.startsWith("#")) {
      content.append(button("tag", "Find " + part, part, part));
    } else if (/^https?:\/\//.test(part)) {
      const link = el("a", "", part);
      link.href = part;
      link.rel = "noopener noreferrer";
      link.target = "_blank";
      content.append(link);
    } else {
      content.append(part.replace(/\n\n$/, ""));
    }
  }
  return content;
}

export function relative(timestamp) {
  const age = Math.max(0, Date.now() / 1000 - timestamp);
  if (age < 60) return "now";
  if (age < 3600) return Math.floor(age / 60) + "m";
  if (age < 86400) return Math.floor(age / 3600) + "h";
  return Math.floor(age / 86400) + "d";
}

export function noteCard(note, author, state, saved) {
  const time = el("time", "", relative(note.created_at));
  time.dataset.time = note.created_at;
  const date = new Date(note.created_at * 1000);
  if (!Number.isNaN(date.getTime())) {
    time.dateTime = date.toISOString();
    time.title = date.toLocaleString();
  }
  const authorButton = button("person", null, author.pubkey, avatar(author, state.demo),
    el("span", "identity", el("strong", "", author.name), el("span", "mono", shortKey(author.npub))));
  const menu = button("note", "Note details", note.id, icon("more"));
  menu.className = "icon";
  const top = el("div", "byline", authorButton, time, menu);
  if (note.reply) top.insertBefore(el("span", "replyTag", icon("reply"), "Reply"), menu);
  const sources = el("div", "sources", icon("radio"));
  for (const url of note.relays) {
    const { name, color } = relayInfo(state, url);
    const dot = el("span", "relayDot");
    dot.style.backgroundColor = color;
    sources.append(button("relay", "Delivered by " + name, url, dot, name));
  }
  const copy = button("copy", "Copy note ID", note.id, icon("copy"));
  const save = button("save", saved ? "Remove from saved" : "Save note", note.id, icon("bookmark"));
  copy.className = save.className = "icon";
  save.setAttribute("aria-pressed", saved);
  const footer = el("div", "noteFooter", sources, copy, save);
  const article = el("article", "card note", top, body(note, state.demo), footer);
  article.dataset.id = note.id;
  return article;
}
