import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { getPublicKey, nip19, verifyEvent } from "nostr-tools";
import { chromium } from "playwright";
import { TestSigner, scan } from "./test-signer.mjs";
import { collect, desktopReader } from "./coverage.mjs";

const fixtureNpub = nip19.npubEncode(getPublicKey(new Uint8Array(32).fill(1)));

// Exercise the production desktop module independently of an installed WebView.
// The fake command boundary lets tests decide when Rust finishes each read.
async function desktop(t) {
  const browser = await chromium.launch();
  const page = await browser.newPage();
  const errors = [];
  t.after(async () => {
    try { await collect(page, { native: true }); }
    finally { await browser.close(); }
    assert.deepEqual(errors, []);
  });
  page.on("pageerror", error => errors.push(error.message));
  await page.route("https://tauri.localhost/", route => route.fulfill({ contentType: "text/html", body: "<!doctype html>" }));
  await page.route("https://tauri.localhost/reader.js", route => route.fulfill({ path: fileURLToPath(desktopReader) }));
  await page.clock.install();
  await page.coverage.startJSCoverage();
  await page.goto("https://tauri.localhost/");
  await page.evaluate(async () => {
    window.calls = [];
    window.__TAURI__ = { core: { invoke(command, args) {
      calls.push([command, args]);
      return window.reply(command, args);
    } } };
    window.reader = await import("/reader.js");
  });
  return page;
}

test("desktop commands keep login proofs and the clipboard separate from feed actions", async t => {
  const page = await desktop(t);
  const result = await page.evaluate(async key => {
    window.reply = async command => {
      if (command === "challenge") return "nonce";
      if (command === "settings") throw "Invalid selection.";
    };
    await reader.profile(key);
    await reader.fetchAvatar("profile-key");
    const challenge = await reader.challenge();
    await reader.login("Nostr proof");
    await reader.copyText("public note ID");
    const error = await reader.settings({ live: false }).catch(error => error.message);
    await reader.retry();
    await reader.logout();
    return { origin: reader.origin, challenge, error, calls };
  }, fixtureNpub);
  assert.deepEqual(result, {
    origin: "https://tauri.localhost", challenge: "nonce", error: "Invalid selection.",
    calls: [
      ["profile", { key: fixtureNpub }], ["avatar", { key: "profile-key" }],
      ["challenge", undefined], ["login", { authorization: "Nostr proof" }],
      ["plugin:clipboard-manager|write_text", { text: "public note ID" }], ["settings", { settings: { live: false } }],
      ["retry", undefined], ["logout", undefined],
    ],
  });
});

test("desktop snapshots are pulled one at a time and late replies cannot reopen the feed", async t => {
  const page = await desktop(t);
  await page.evaluate(() => {
    window.events = [];
    window.reply = async command => {
      if (command === "subscribe") return 0; // The first native token.
      if (command === "next_snapshot") {
        window.read = Promise.withResolvers();
        return read.promise;
      }
    };
    window.stopReading = reader.subscribe(value => events.push(value), () => events.push("offline"));
  });
  const check = () => page.evaluate(() => ({ events, calls }));
  const start = ["subscribe", undefined], read = ["next_snapshot", { token: 0 }], end = ["unsubscribe", { token: 0 }];
  assert.deepEqual(await check(), { events: [], calls: [start, read] });
  await page.evaluate(() => read.resolve('{"notes":[1]}'));
  assert.deepEqual(await check(), { events: [{ notes: [1] }], calls: [start, read, read] });
  await page.evaluate(() => {
    stopReading();
    read.resolve("null");
  });
  assert.deepEqual(await check(), { events: [{ notes: [1] }], calls: [start, read, read, end] });
});

test("desktop retries release the old reader and page teardown cancels outstanding IPC", async t => {
  const page = await desktop(t);
  await page.evaluate(() => {
    window.events = [];
    window.reply = async command => {
      if (command === "subscribe") return 1;
      if (command === "next_snapshot") throw "lost";
      if (command === "unsubscribe") throw "already closed";
    };
    window.start = () => reader.subscribe(value => events.push(value), () => events.push("offline"));
    window.stopReading = start();
  });
  await page.evaluate(() => {
    window.pending = Promise.withResolvers();
    window.reply = command => command === "subscribe" ? pending.promise : Promise.resolve();
  });
  await page.clock.fastForward(2_000);
  await page.evaluate(() => {
    stopReading();
    pending.resolve(2);
  });
  await page.evaluate(() => {
    window.pending = Promise.withResolvers();
    window.reply = async command => {
      if (command === "subscribe") return 3;
      if (command === "next_snapshot") return pending.promise;
    };
    start();
  });
  await page.evaluate(() => {
    dispatchEvent(new Event("pagehide"));
    pending.reject("closed");
  });
  await page.clock.fastForward(5_000);
  assert.deepEqual(await page.evaluate(() => ({ events, calls })), {
    events: ["offline"],
    calls: [
      ["subscribe", undefined], ["next_snapshot", { token: 1 }], ["unsubscribe", { token: 1 }],
      ["subscribe", undefined], ["unsubscribe", { token: 2 }],
      ["subscribe", undefined], ["next_snapshot", { token: 3 }], ["unsubscribe", { token: 3 }],
    ],
  });
});

// Each test owns a reader, including its signed sample network and relay settings.
async function openFeed(t, { mobile = false, beforeLoad, signer, signedOut = false, native = false } = {}) {
  const server = spawn(process.env.CARGO || "cargo", [
    "run", "--locked", "--example", "outbox_feed", "--", "--port", "0", "--test-relays",
    ...signedOut ? [] : ["--pubkey", fixtureNpub],
  ], { cwd: new URL("../../../", import.meta.url), stdio: ["ignore", "pipe", "inherit"] });
  const exit = once(server, "exit");
  const errors = [];
  let browser, page;
  t.after(async () => {
    try {
      if (page) await collect(page, { native });
    } finally {
      await browser?.close();
      server.kill("SIGINT");
      assert.deepEqual(await exit, [0, null]);
    }
    assert.deepEqual(errors, []);
  });
  const lines = createInterface({ input: server.stdout });
  const [line] = await Promise.race([once(lines, "line"), exit]);
  const origin = String(line).match(/http:\/\/127\.0\.0\.1:\d+/)?.[0];
  assert.ok(origin, "The reader did not announce a loopback address");

  browser = await chromium.launch();
  const context = await browser.newContext({
    viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 1100 },
    isMobile: mobile, hasTouch: mobile, reducedMotion: "reduce",
    permissions: ["clipboard-read", "clipboard-write"],
  });
  page = await context.newPage();
  page.setDefaultTimeout(8000);
  page.on("pageerror", error => errors.push(error.message));
  await page.route("**/*", route => {
    const url = route.request().url();
    if (new URL(url).origin === origin) return route.continue();
    errors.push("Unexpected request to " + url);
    return route.abort();
  });
  if (native) await page.route("**/reader.js", route => route.fulfill({ path: fileURLToPath(desktopReader) }));
  await page.routeWebSocket("**/*", socket => {
    if (signer) return signer.accept(socket);
    errors.push("The browser tried to open a relay socket " + socket.url());
    return socket.close();
  });
  await page.clock.install();
  if (beforeLoad) await page.addInitScript(beforeLoad);
  await page.coverage.startJSCoverage();
  await page.goto(origin);
  const notes = page.getByRole("article");
  if (!signedOut) await notes.nth(12).waitFor();
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  const button = name => page.getByRole("button", { name, exact: typeof name === "string" });
  const link = name => page.getByRole("link", { name, exact: true });
  return { page, button, link, notes, dialog: page.getByRole("dialog") };
}

test("desktop filters, searches and saves a note with its real delivery routes", async t => {
  const { page, button, link, notes, dialog } = await openFeed(t);
  await page.getByText("12/12 covered").waitFor();
  await link("Skip to feed").focus();
  await page.keyboard.press("Enter");
  assert.ok(await page.locator("main").evaluate(main => document.activeElement === main));
  await page.keyboard.press("Control+k");
  await page.getByRole("searchbox").waitFor();
  await page.keyboard.press("Escape");
  await button("Originals").click();
  assert.equal(await notes.count(), 11);
  await button("Replies").click();
  assert.equal(await notes.getByText("Reply", { exact: true }).count(), 2);
  await button("Media").click();
  assert.equal(await notes.count(), 2);
  await button("Enlarge image").first().click();
  await dialog.getByRole("img", { name: /lake/ }).waitFor();
  await button("Close").click();
  await button("All notes").click();

  await page.keyboard.press("/");
  const search = page.getByRole("searchbox");
  await search.fill("missing from sample");
  await page.getByText(/No matches/).waitFor();
  await search.fill("relay offline");
  assert.equal(await notes.count(), 1);
  await button("Find #nostr").click();
  assert.equal(await search.inputValue(), "#nostr");
  await page.keyboard.press("Escape");

  const first = notes.first();
  const id = await first.getAttribute("data-id");
  const age = await first.locator("time").innerText();
  await page.clock.fastForward(60_000);
  assert.notEqual(await first.locator("time").innerText(), age);
  await first.getByRole("button", { name: "Copy note ID" }).click();
  await page.getByText("Note ID copied").waitFor();
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), id);
  await first.getByRole("button", { name: "Delivered by Harbor" }).waitFor();
  await button("Note details").first().click();
  await dialog.getByText(id).click();
  await dialog.getByText("Copied").waitFor();
  await dialog.getByRole("button", { name: /Cedar/ }).click();
  await dialog.getByText(/Following on this relay · 7/).waitFor();
  await dialog.getByRole("button", { name: "View Maya Chen" }).click();
  await dialog.getByText(/Cedar, Harbor/).waitFor();
  await button("View notes by this person").click();
  assert.equal(await notes.count(), 2);
  await button("Save note").first().click();
  await button("Switch theme").click();
  await link("Saved").click();
  await page.getByRole("heading", { name: "Saved" }).waitFor();
  await button("Remove from saved").waitFor();
  // Drop one SSE request. The browser retries and receives a full snapshot.
  await page.route("**/api/events", route => route.abort("internetdisconnected"), { times: 1 });
  await collect(page);
  await page.coverage.startJSCoverage();
  await page.reload();
  await page.getByText(/Trying again/).waitFor();
  await button("Remove from saved").waitFor();
  assert.equal(await notes.getAttribute("data-id"), id);
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  await button("Remove from saved").click();
  await page.getByText(/Save a note/).waitFor();

  await link("Feed").click();
  await button("Load older notes").click();
  await page.getByText(/basil has officially/).waitFor();
  await button("Load older notes").click();
  await page.getByText("Last 7 days").waitFor();
  await notes.nth(20).waitFor();
});

test("mobile controls pause real subscriptions and narrow the outbox selection", async t => {
  const { page, button, link, dialog } = await openFeed(t, { mobile: true });
  for (const live of [false, true]) {
    await button(live ? /Resume live updates/ : /Pause live updates/).tap();
    await page.waitForFunction(async live => {
      const { settings, feed } = await (await fetch("/api/state")).json();
      return settings.live === live && feed.relays.length === 5 &&
        feed.relays.every(relay => (relay.requests > 0) === live);
    }, live, { polling: 100 });
  }
  await link("Relays").tap();
  await page.getByText("12/12 covered").waitFor();
  await page.getByText("5 requests").waitFor();
  await page.setViewportSize({ width: 1200, height: 900 });
  await page.getByRole("heading", { name: "Following", exact: true }).waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("heading", { name: "Following", exact: true }).waitFor({ state: "hidden" });
  await button("Relay settings").tap();
  await dialog.getByRole("slider", { name: /Connection limit/ }).press("Home");
  await dialog.getByRole("slider", { name: /Relays per person/ }).press("Home");
  for (const name of ["Cedar", "Harbor"]) {
    const relay = dialog.getByRole("checkbox", { name });
    assert.ok(await relay.isChecked());
    await relay.uncheck();
  }
  await page.route("**/api/settings", route => route.fulfill({ status: 400, body: "Invalid selection." }), { times: 1 });
  await button("Apply settings").tap();
  await dialog.getByText("Invalid selection.").waitFor();
  await button("Apply settings").tap();
  await page.getByText("6/12 covered").waitFor();
  const { feed, settings } = await page.evaluate(async () => (await fetch("/api/state")).json());
  assert.equal(settings.max_connections, 1);
  assert.equal(settings.max_per_author, 1);
  assert.deepEqual(settings.fallbacks, []);
  assert.equal(feed.relays.length, 1);
  assert.match(feed.relays[0].url, /\/cedar$/);
  assert.equal(feed.relays[0].authors.length, 6);
  await button("About this example").tap();
  await dialog.getByText("About Outbox").waitFor();
  await button("Close").tap();
  await link("People").tap();
  await button(/^View Nico Reyes/).tap();
  await dialog.getByText(/No relay is selected/).waitFor();
  await button("Close").tap();
  await button(/^Account/).tap();
  await dialog.getByText(/Read only/).waitFor();
  await collect(page);
  await page.coverage.startJSCoverage();
  await button("Sign out").tap();
  const input = page.getByLabel("Public key");
  await input.waitFor();
  assert.equal(await page.evaluate(async () => (await fetch("/api/state")).json()), null);
  const submits = [];
  page.on("request", r => { if (r.method() === "POST") submits.push(r.postDataJSON()); });
  for (const bad of ["nsec1secret", "11".repeat(32), "someone@example.com", "npub1bad"]) {
    await input.fill(bad);
    await button("Open feed").tap();
    await page.getByText(/Enter a valid public/).waitFor();
    assert.equal(await input.inputValue(), "");
  }
  assert.deepEqual(submits, []);
  await page.route("**/api/profile", route => route.fulfill({ status: 503 }), { times: 1 });
  await input.fill("nostr:" + fixtureNpub);
  await button("Open feed").tap();
  await page.getByText(/Check the local reader/).waitFor();
  await collect(page);
  await page.coverage.startJSCoverage();
  await button("Open feed").tap();
  await button(/^Account/).waitFor();
  assert.deepEqual(submits, [{ key: fixtureNpub }, { key: fixtureNpub }]);
  await link("Relays").tap();
  await page.getByText("12/12 covered").waitFor();
  await button("Search notes and people").tap();
  await page.getByRole("searchbox").fill("tomatoes");
  await page.getByText(/Six tomatoes/).waitFor();
});

// Capture the real signed sample, then use its EventSource to replay public
// edge cases without contacting a public relay or external image host.
async function replay(t) {
  const browser = await openFeed(t, {
    beforeLoad: () => {
      window.EventSource = class extends EventSource {
        constructor(...args) {
          super(...args);
          window.events = this;
        }
      };
    },
  });
  const { page } = browser;
  // Replayed snapshots can look like public accounts. Never resolve their
  // synthetic picture metadata outside the test.
  await page.route("**/api/avatar/*", route => route.fulfill({ status: 404 }));
  const state = await page.evaluate(async () => {
    window.events.close();
    return (await fetch("/api/state")).json();
  });
  const send = snapshot => page.evaluate(view => {
    window.events.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(view) }));
  }, snapshot);
  return { ...browser, state, send };
}

async function thumbnail(page, color) {
  return page.evaluate(color => {
    const tile = document.createElement("canvas");
    tile.width = 4;
    tile.height = 2;
    const pen = tile.getContext("2d");
    pen.fillStyle = color;
    pen.fillRect(0, 0, tile.width, tile.height);
    return tile.toDataURL();
  }, color);
}

test("the header, relay map, notes and people share local portraits across live updates", async t => {
  const { state, page, send, button, link, dialog } = await replay(t);
  const { feed } = state;
  const { owner } = feed;
  const first = feed.notes[0];
  const author = feed.people.find(person => person.pubkey === first.pubkey);
  const [missing, external, corrupt] = feed.people.filter(person => person !== author);
  state.demo = false;
  feed.people = [author, missing, external, corrupt];
  feed.total_follows = feed.people.length;
  feed.relays = [{ ...feed.relays[0], authors: feed.people.map(person => person.pubkey) }];
  feed.notes = [first, { ...first, id: "ab".repeat(32) }];
  missing.name = "🧑🏽‍💻 Ada";
  for (const person of [owner, ...feed.people]) person.picture = "https://media.example/" + person.pubkey;

  const pending = Promise.withResolvers(), requests = [];
  let photo = await thumbnail(page, "#3355aa");
  let recovered = false;
  await page.route("**/api/avatar/*", async route => {
    const key = new URL(route.request().url()).pathname.split("/").pop();
    requests.push(key);
    if (key === author.pubkey) await pending.promise;
    if (key === missing.pubkey && !recovered) return route.fulfill({ status: 404 });
    const body = key === external.pubkey ? "https://untrusted.example/portrait.png"
      : key === corrupt.pubkey ? "data:image/png;base64,NA==" : photo;
    return route.fulfill({ body });
  });
  const started = page.waitForRequest("**/api/avatar/" + author.pubkey);
  const responses = [owner, ...feed.people].map(person => page.waitForResponse("**/api/avatar/" + person.pubkey));
  await send(state);
  await started;
  author.name = "Updated Name";
  feed.loading = true;
  await send(state);
  pending.resolve();
  await Promise.all(responses);
  assert.equal(await page.locator("#status").textContent(), "");
  for (const id of ["#account", ".reader", ".satellite", "#follows", "article"]) {
    const image = page.locator(id + " .avatar img").first();
    await image.waitFor();
    assert.equal(await image.getAttribute("src"), photo);
    assert.equal(await image.evaluate(node => getComputedStyle(node).objectFit), "cover");
  }
  await button(/^Account/).click();
  await dialog.locator(".avatar img").waitFor();
  await page.keyboard.press("Escape");
  await link("People").click();
  const faces = page.locator("#items .personRow .avatar");
  await faces.first().locator("img").waitFor();
  assert.equal(await faces.nth(1).textContent(), "🧑🏽‍💻A");
  assert.equal(await faces.locator("img").count(), 1);
  await faces.first().click();
  await dialog.locator(".avatar img").waitFor();
  await page.keyboard.press("Escape");
  assert.deepEqual(requests.sort(), [owner, ...feed.people].map(p => p.pubkey).sort());

  const mounted = await faces.first().elementHandle();
  feed.loading = false;
  await send(state);
  assert.ok(await mounted.evaluate(node => node.isConnected));
  recovered = true;
  await page.clock.fastForward(61_000);
  await faces.nth(1).locator("img").waitFor();
  assert.equal(requests.filter(key => key === missing.pubkey).length, 2);

  photo = await thumbnail(page, "#aa5533");
  author.picture += "/new";
  await send(state);
  await page.waitForFunction(url => document.querySelector("#items .avatar img")?.src === url, photo);
  assert.equal(requests.filter(key => key === author.pubkey).length, 2);
  state.pubkey = owner.pubkey = "ec".repeat(32);
  await send(state);
  await page.locator("article .avatar img").first().waitFor();
  assert.equal(requests.filter(key => key === author.pubkey).length, 3);
});

test("hidden portraits stay idle and scrolling through many profiles bounds the cache", async t => {
  const { page } = await replay(t);
  const photo = await thumbnail(page, "#00aabb");
  const requests = [];
  await page.route("**/api/avatar/*", route => {
    requests.push(route.request().url());
    return route.fulfill({ body: photo });
  });
  await page.evaluate(async () => {
    const { avatar } = await import("/view.js");
    const grid = document.createElement("section");
    grid.id = "portraits";
    grid.style.cssText = "position:fixed;inset:0;display:grid;grid-template-columns:repeat(16,40px)";
    window.face = i => avatar({
      name: "Profile " + i, pubkey: i.toString(16).padStart(64, "0"), picture: "https://media.example/" + i,
    }, false);
    for (let i = 0; i <= 130; i++) grid.append(face(i));
    grid.lastChild.style.display = "none";
    document.body.append(grid);
  });
  await page.waitForFunction(() => document.querySelectorAll("#portraits img").length === 130);
  assert.equal(requests.length, 130);
  await page.evaluate(() => {
    const grid = document.querySelector("#portraits");
    const mounted = grid.children[1];
    mounted.remove();
    grid.insertBefore(mounted, grid.children[1]);
    grid.lastChild.style.display = "grid";
    grid.replaceChild(face(0), grid.firstChild);
  });
  await page.waitForFunction(() => document.querySelectorAll("#portraits img").length === 131);
  assert.equal(requests.length, 132);
});

test("live arrivals keep the reading position and untrusted public content stays inert", async t => {
  const { state, send, page, button, link, notes, dialog } = await replay(t);
  const { feed } = state;
  const first = feed.notes[0];
  const scroll = await page.evaluate(() => { window.scrollTo(0, 980); return scrollY; });
  const arrival = { ...first, content: "Just arrived", id: "ab".repeat(32), created_at: Math.floor(Date.now() / 1000) };
  feed.notes.unshift(arrival);
  await send(state);
  assert.equal(await page.evaluate(() => scrollY), scroll);
  assert.equal(await notes.first().getAttribute("data-id"), first.id);
  await button("1 new note").click();
  assert.equal(await notes.first().getAttribute("data-id"), arrival.id);
  await notes.first().getByText("now", { exact: true }).waitFor();
  await send({ ...state, feed: { ...feed, notes: [
    { ...arrival, id: "ac".repeat(32), created_at: arrival.created_at + 2 },
    { ...arrival, id: "ad".repeat(32), created_at: arrival.created_at + 1 },
    ...feed.notes,
  ] } });
  await button("2 new notes").waitFor();
  await page.evaluate(() => window.events.dispatchEvent(new Event("error")));
  await page.getByText(/Connection lost/).waitFor();
  assert.ok(await button(/Pause live updates/).isDisabled());

  const retry = page.waitForRequest("**/api/retry");
  await send({ ...state, feed: { ...feed, error: "Sample relay offline" } });
  await button("Retry").click();
  assert.deepEqual((await retry).postDataJSON(), {});

  state.demo = false;
  state.pubkey = "ec".repeat(32);
  state.allowed = Array.from({ length: 7 }, (_, i) => "wss://relay" + i + ".example/");
  await send({ ...state, feed: { ...feed, notes: [], people: [], relays: [], owner: {}, total_follows: 0 } });
  await button(/^Account/).click();
  await dialog.getByText(/Public profile/).waitFor();
  await page.mouse.click(5, 5);
  await dialog.waitFor({ state: "hidden" });
  feed.total_follows = 500;
  feed.failed_lookups = 2;
  feed.relays = state.allowed.map((url, i) => ({
    ...feed.relays[i % 5], url, connected: i > 1, unhealthy: i === 1, partial: i === 2,
  }));
  feed.relays[2].authors = [arrival.pubkey];
  const author = feed.people.find(person => person.pubkey === arrival.pubkey);
  author.name = "🧑🏽‍💻 Ada <b>Untrusted</b>";
  author.picture = "https://external.example/avatar.jpg";
  arrival.content = '<img src=x onerror="alert(1)"> https://external.example/test.jpg';
  arrival.relays = [state.allowed[0], state.allowed[1]];
  feed.notes = [arrival];
  await send(state);
  await page.getByText(/Showing the first 12 of 500/).waitFor();
  await page.getByText(/Some profiles could not be loaded \(2\)/).waitFor();
  await notes.getByText(author.name, { exact: true }).waitFor();
  assert.equal(await notes.locator(".avatar").textContent(), "🧑🏽‍💻A");
  await notes.getByText(/<img src=x/).waitFor();
  assert.equal(await notes.locator("b, img").count(), 0);
  assert.equal(await link("https://external.example/test.jpg").getAttribute("rel"), "noopener noreferrer");
  await button(/relay2.example .*Partial history/).click();
  await dialog.getByText(/History may be incomplete/).waitFor();
  await button("Close").click();
  for (const [index, status] of [[0, "Idle"], [1, "Unhealthy"]]) {
    await button("Delivered by relay" + index + ".example").click();
    await dialog.getByText(new RegExp(status)).waitFor();
    await button("Close").click();
  }

  await button("Save note").click();
  await page.clock.fastForward(3000);
  await page.getByText("Note saved", { exact: true }).waitFor({ state: "hidden" });
  feed.relays = [];
  feed.people = [];
  feed.total_follows = 0;
  feed.notes = [];
  await send(state);
  await link("People").click();
  await page.getByText("This profile follows no one.").waitFor();
  await link("Saved").click();
  await page.getByRole("heading", { name: "Saved" }).waitFor();
  await button("Note details").click();
  await dialog.getByText(state.allowed[0], { exact: true }).waitFor();
  await button("Close").click();
  await button("Delivered by relay0.example").click();
  await dialog.getByText(/Outside the current selection/).waitFor();
  await button("Close").click();
  await notes.getByText(author.name, { exact: true }).click();
  await button("View notes by this person").click();
  assert.equal(await page.getByRole("searchbox").inputValue(), author.npub);
  await button("Close search").click();
  await page.getByText(/No notes yet/).waitFor();
  await button(/^Account/).click();
  await dialog.getByText(/Read only/).waitFor();
  await button("Close").click();

  feed.error = "No verified follow list";
  await send(state);
  await page.route("**/api/retry", route => route.fulfill({ status: 503, body: "" }));
  await button("Retry").click();
  await page.getByText("Could not update the feed.").waitFor();
});

test("a full saved list keeps its oldest note and the timeline respects the display limit", async t => {
  const { page, state, send, notes, button, link } = await replay(t);
  const { feed } = state;
  state.demo = false;
  const first = feed.notes[0];
  const author = feed.people.find(person => person.pubkey === first.pubkey);
  feed.notes = Array.from({ length: 250 }, (_, i) => ({
    ...first, content: "Note " + i, created_at: first.created_at - i, id: i.toString(16).padStart(64, "0"),
  }));
  const saved = feed.notes.slice(-100).map(note => [note.id, { note, author }]);
  await page.evaluate(([key, items]) => {
    localStorage.setItem("saved:" + key, JSON.stringify(items));
  }, [state.pubkey, saved]);
  await send(state);
  await page.getByText("Latest 250 notes").waitFor();
  assert.equal(await notes.count(), 250);
  await button("Save note").first().click();
  await page.getByText(/Remove a saved note to make room/).waitFor();
  await link("Saved").click();
  await page.getByRole("heading", { name: "Saved" }).waitFor();
  await notes.getByText("Note 150", { exact: true }).waitFor();
  assert.equal(await notes.count(), 100);
});

test("bookmarks and themes tolerate unavailable browser storage", async t => {
  const { page, button, link } = await openFeed(t, {
    beforeLoad: () => {
      Object.defineProperty(window, "localStorage", {
        get() { throw new DOMException("Storage is disabled", "SecurityError"); },
      });
    },
  });
  await button("Switch theme").click();
  await page.getByText(/only last for this session/).waitFor();
  await button("Save note").first().click();
  await link("Saved").click();
  await button("Remove from saved").waitFor();
});

test("Sigport signs the desktop audience once and ignores a cancelled IPC challenge", async t => {
  const signer = new TestSigner();
  const { page, button } = await openFeed(t, {
    signedOut: true, native: true, signer,
    beforeLoad: () => {
      window.__TAURI__ = { core: { async invoke(command, args) {
        if (command === "challenge") {
          if (window.pending) return "ab".repeat(32);
          window.pending = Promise.withResolvers();
          return pending.promise;
        }
        if (command === "login") return window.proof = args.authorization;
        throw Error("Unexpected desktop command");
      } } };
    },
  });
  const requests = [];
  page.on("request", r => { if (r.method() === "POST") requests.push(r.url()); });
  async function connect() {
    await button("Connect remote signer").click();
    await page.locator("#code").fill(signer.bunker);
    await button("Connect").click();
  }
  await connect();
  await page.waitForFunction(() => !!window.pending);
  await button("Back").click();
  await page.evaluate(() => pending.resolve("cd".repeat(32)));
  // Keep the login document mounted so we can inspect the proof after redirect.
  await page.route(page.url(), route => route.fulfill({ status: 204 }));
  const redirect = page.waitForResponse(page.url());
  await connect();
  await redirect;
  const proof = await page.evaluate(() => window.proof);
  assert.match(proof, /^Nostr /);
  const event = JSON.parse(Buffer.from(proof.slice(6), "base64").toString("utf8"));
  assert.ok(verifyEvent(event));
  assert.deepEqual(event.tags, [
    ["u", "https://tauri.localhost/api/login"], ["method", "POST"], ["challenge", "ab".repeat(32)],
  ]);
  assert.deepEqual(signer.calls, ["connect", "get_public_key", "connect", "get_public_key", "sign_event"]);
  assert.deepEqual(requests, []);
});

test("Sigport QR pairing requests one sign-in proof and follows the signing identity", async t => {
  const signer = new TestSigner();
  const { page, button, notes, dialog } = await openFeed(t, { signedOut: true, signer });
  const other = await page.context().newPage();
  await button("Connect remote signer").click();
  await button("Copy pairing link").click();
  await page.getByText(/Pairing link copied/).waitFor();
  const uri = await scan(page);
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), uri);
  const proof = page.waitForRequest("**/api/login");
  signer.pair(uri);
  await notes.nth(12).waitFor();
  const request = await proof;
  assert.equal(request.postData(), null);
  const token = (await request.allHeaders()).authorization;
  assert.match(token, /^Nostr /);
  const event = JSON.parse(Buffer.from(token.slice(6), "base64").toString("utf8"));
  assert.deepEqual(event.tags.slice(0, 2), [["u", request.url()], ["method", "POST"]]);
  assert.match(event.tags[2][1], /^[a-f0-9]{64}$/);
  assert.deepEqual(signer.calls, ["get_public_key", "sign_event"]);
  const session = await page.evaluate(async () => (await fetch("/api/state")).json());
  assert.equal(session.access, "remote");
  assert.equal(session.feed.owner.npub, fixtureNpub);
  assert.equal(session.pubkey, event.pubkey);
  assert.deepEqual(await page.evaluate(() => [Object.keys(localStorage), Object.keys(sessionStorage)]), [[], []]);
  await other.goto(page.url());
  await other.getByRole("article").first().waitFor();
  await button(/^Account/).click();
  await dialog.getByText(/Signed in with a remote signer/).waitFor();
  await collect(page);
  await page.coverage.startJSCoverage();
  await button("Sign out").click();
  await Promise.all([page, other].map(tab => tab.getByLabel("Public key").waitFor()));
  assert.equal(await page.evaluate(async () => (await fetch("/api/state")).json()), null);
});

test("backing out during approval closes the signer without submitting a proof", { timeout: 30_000 }, async t => {
  const signer = new TestSigner();
  signer.waitForApproval = Promise.withResolvers();
  const { page, button } = await openFeed(t, { signedOut: true, signer });
  const requests = [];
  page.on("request", r => { if (r.method() === "POST") requests.push(new URL(r.url()).pathname); });
  await button("Connect remote signer").click();
  await button("Copy pairing link").waitFor();
  signer.pair(await scan(page));
  await signer.waitForApproval.promise;
  await button("Back").click();
  await page.getByLabel("Public key").waitFor();
  await page.clock.fastForward(181_000);
  assert.equal(signer.subscriptions.size, 0);
  assert.equal(await page.locator("#message").textContent(), "");
  assert.deepEqual(requests, ["/api/challenge"]);
  assert.equal(await page.evaluate(async () => (await fetch("/api/state")).json()), null);
});

test("pasted bunker URLs, rejection, cancellation and expiry stay within the sign-in page", async t => {
  const signer = new TestSigner();
  const { page, button, notes } = await openFeed(t, { mobile: true, signedOut: true, signer });
  const connect = button("Connect remote signer");
  const code = page.locator("#code");
  await connect.click();
  const copy = button("Copy pairing link");
  await copy.waitFor();
  await page.evaluate(() => {
    Object.defineProperty(navigator, "clipboard", { value: { writeText: async () => { throw Error("denied"); } } });
  });
  await copy.click();
  await page.getByText(/Couldn’t copy/).waitFor();
  for (const bad of ["nsec1secret", signer.bunker.replace("wss:", "ws:"), signer.bunker.replace("wss:", "bad")]) {
    await code.fill(bad);
    // macOS 14 shipped without URL.parse. Restore it for Playwright's own WebSocket mock.
    await page.evaluate(() => {
      const parse = URL.parse;
      try {
        delete URL.parse;
        document.querySelector("#bunker").requestSubmit();
      } finally { URL.parse = parse; }
    });
    await page.getByText(/Use a bunker/).waitFor();
    assert.equal(await code.inputValue(), "");
  }
  await button("Back").click();
  await connect.click();
  await copy.waitFor();
  await page.clock.fastForward(181_000);
  await page.getByText(/Pairing timed out/).waitFor();
  assert.deepEqual(signer.calls, []);
  // Restore real time for NIP-98 freshness.
  await page.clock.setSystemTime(new Date());
  for (const mode of ["reject", "mismatch", "approve"]) {
    if (mode === "approve") {
      await collect(page);
      await page.coverage.startJSCoverage();
    }
    signer.reject = mode === "reject";
    signer.mismatch = mode === "mismatch";
    await connect.click();
    await code.fill(signer.bunker);
    await button("Connect").click();
    if (mode !== "approve") {
      await page.getByText(/Sign-in didn’t finish/).waitFor();
      assert.equal(await page.evaluate(async () => (await fetch("/api/state")).json()), null);
    }
  }
  await notes.nth(12).waitFor();
  assert.deepEqual(signer.calls, Array(3).fill(["connect", "get_public_key", "sign_event"]).flat());
  assert.deepEqual(await page.evaluate(() => [Object.keys(localStorage), Object.keys(sessionStorage)]), [[], []]);
});

test("sign-out redirects once when the live stream beats the HTTP response", async t => {
  const { page, button } = await openFeed(t);
  const origin = page.url();
  let redirects = 0;
  await page.route(origin, route => {
    redirects++;
    return route.fulfill({ status: 204 });
  });
  // Hold back the real POST response until the server has notified the tab
  // over SSE. A 204 keeps this document alive to observe both callbacks.
  const redirected = page.waitForResponse(origin);
  await page.route("**/api/logout", async route => {
    const response = await route.fetch();
    await redirected;
    await route.fulfill({ response });
  });
  await button(/^Account/).click();
  await button("Sign out").click();
  await redirected;
  await page.locator('[data-action="logout"]:enabled').waitFor();
  assert.equal(await page.evaluate(async () => (await fetch("/api/state")).json()), null);
  assert.equal(redirects, 1);
});

// A 204 on the next document request leaves the previous page mounted. This
// makes it possible to assert that the signer is closed before page teardown.
test("sign-in and sign-out finish even when the next document fails to load", async t => {
  const signer = new TestSigner();
  const { page, button, notes } = await openFeed(t, { signedOut: true, signer });
  const origin = page.url();
  const state = () => page.evaluate(async () => (await fetch("/api/state")).json());
  async function interruptReload(action) {
    await page.route(origin, route => route.fulfill({ status: 204 }), { times: 1 });
    const redirected = page.waitForResponse(origin);
    await action();
    assert.equal((await redirected).status(), 204);
    await collect(page);
    await page.coverage.startJSCoverage();
  }
  await page.emulateMedia({ colorScheme: "dark" });
  await page.reload();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  await page.getByLabel("Public key").fill(fixtureNpub);
  await interruptReload(() => button("Open feed").click());
  assert.equal((await state()).access, "read-only");
  await page.reload();
  await notes.first().waitFor();
  await button(/^Account/).click();
  await interruptReload(() => button("Sign out").click());
  assert.equal(await state(), null);

  await page.reload();
  await button("Connect remote signer").click();
  await button("Copy pairing link").click();
  await page.getByText(/Pairing link copied/).waitFor();
  const uri = await scan(page);
  await interruptReload(() => signer.pair(uri));
  assert.equal((await state()).access, "remote");
  assert.equal(signer.subscriptions.size, 0);
  await page.reload();
  await notes.first().waitFor();
  await interruptReload(() => page.evaluate(() => fetch("/api/logout", { method: "POST" }).then(r => r.ok)));
  assert.equal(await state(), null);
});
