import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import test from "node:test";
import { chromium } from "playwright";
import { collect } from "./coverage.mjs";

// Each test owns a reader, including its signed sample network and relay settings.
async function openFeed(t, { mobile = false, beforeLoad } = {}) {
  const server = spawn(process.env.CARGO || "cargo", [
    "run", "--locked", "--example", "outbox_feed", "--", "--port", "0",
  ], { cwd: new URL("../../../", import.meta.url), stdio: ["ignore", "pipe", "inherit"] });
  const exit = once(server, "exit");
  const errors = [];
  let browser, page;
  t.after(async () => {
    try {
      if (page) await collect(page);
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
  page = await browser.newPage({
    viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 1100 },
    isMobile: mobile, hasTouch: mobile, reducedMotion: "reduce",
    permissions: ["clipboard-read", "clipboard-write"],
  });
  page.setDefaultTimeout(8000);
  page.on("pageerror", error => errors.push(error.message));
  await page.route("**/*", route => {
    const url = route.request().url();
    if (new URL(url).origin === origin) return route.continue();
    errors.push("Unexpected request to " + url);
    return route.abort();
  });
  await page.routeWebSocket("**/*", socket => {
    errors.push("The browser tried to open a relay socket " + socket.url());
    return socket.close();
  });
  await page.clock.install();
  if (beforeLoad) await page.addInitScript(beforeLoad);
  await page.coverage.startJSCoverage();
  await page.goto(origin);
  const notes = page.getByRole("article");
  await notes.nth(12).waitFor();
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
  await dialog.getByRole("checkbox", { name: "Cedar" }).uncheck();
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
  await button(/^Choose feed/).tap();
  await dialog.getByRole("textbox").fill("invalid");
  await button("Open public feed").tap();
  await dialog.getByText("Enter a public key only.").waitFor();
  await dialog.getByRole("textbox").fill("npub1bad");
  await button("Open public feed").tap();
  await dialog.getByText(/checksum/).waitFor();
  await button("Restart sample feed").tap();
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
  const state = await page.evaluate(async () => {
    window.events.close();
    return (await fetch("/api/state")).json();
  });
  const send = snapshot => page.evaluate(view => {
    window.events.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(view) }));
  }, snapshot);
  return { ...browser, state, send };
}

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

  const requests = [];
  await page.route("**/api/profile", route => {
    requests.push(route.request().postDataJSON().key);
    return route.fulfill({ status: 204 });
  });
  await send({ ...state, feed: { ...feed, error: "Sample relay offline" } });
  await button("Retry").click();
  await button(/^Choose feed/).click();
  await dialog.getByRole("textbox").fill(feed.owner.npub);
  await button("Open public feed").click();
  await dialog.waitFor({ state: "hidden" });
  assert.deepEqual(requests, [null, feed.owner.npub]);

  state.demo = false;
  state.pubkey = "ec".repeat(32);
  state.allowed = Array.from({ length: 7 }, (_, i) => "wss://relay" + i + ".example/");
  await send({ ...state, feed: { ...feed, notes: [], people: [], relays: [], owner: {}, total_follows: 0 } });
  await button(/^Choose feed/).click();
  await dialog.getByText(/a public profile/).waitFor();
  await page.mouse.click(5, 5);
  await dialog.waitFor({ state: "hidden" });
  feed.total_follows = 500;
  feed.relays = state.allowed.map((url, i) => ({
    ...feed.relays[i % 5], url, connected: i > 1, unhealthy: i === 1, partial: i === 2,
  }));
  feed.relays[2].authors = [arrival.pubkey];
  const author = feed.people.find(person => person.pubkey === arrival.pubkey);
  author.name = "<b>Untrusted</b>";
  author.picture = "https://external.example/avatar.jpg";
  arrival.content = '<img src=x onerror="alert(1)"> https://external.example/test.jpg';
  arrival.relays = [state.allowed[0], state.allowed[1]];
  feed.notes = [arrival];
  await send(state);
  await page.getByText(/Showing the first 12 of 500/).waitFor();
  await notes.getByText(author.name, { exact: true }).waitFor();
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
  await button(/^Choose feed/).click();
  await dialog.getByText(/feed from public relays/).waitFor();
  await button("Close").click();

  feed.error = "No verified follow list";
  await send(state);
  await page.route("**/api/profile", route => route.fulfill({ status: 503, body: "" }));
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
