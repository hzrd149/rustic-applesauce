import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { build } from "esbuild";
import * as nip19 from "nostr-tools/nip19";
import { finalizeEvent, getPublicKey, verifyEvent } from "nostr-tools/pure";
import { chromium } from "playwright";

const html = String.raw`<!doctype html><html><head><meta charset="utf-8"></head><body>
<script>
const sdk = window.napplet;
const results = (window.results = { messages: [], intents: [], changes: [], uploads: [] });
sdk.shell.onReady((env) => {
  results.initialized = env;
});
sdk.identity.onChanged((pubkey) => results.changes.push(pubkey));
sdk.upload.onStatus((status) => results.uploads.push(status));
sdk.intent.onDelivery((delivery) => {
  sdk.intent.available(JSON.stringify(delivery)).then((x) => results.intents.push(x));
});
sdk.intent.onChanged(() => {
  sdk.intent.available("barrier").then((x) => results.intents.push(x));
});
window.testApi = {
  inspect: async () => ({
    env: await sdk.shell.ready(),
    initialized: results.initialized,
    services: sdk.shell.services,
    publicKey: await sdk.identity.getPublicKey(),
    supports: sdk.shell.supports("identity"),
    origin: window.origin,
    referrer: document.referrer,
  }),
  query: () => sdk.outbox.query({ kinds: [1] }),
  denied: () => sdk.outbox.publish({ kind: 1, content: "do not publish", tags: [] }),
  permitted: () =>
    sdk.outbox.publish(
      { kind: 1, content: "allowed fixture", tags: [], created_at: 1700000000 },
      { relays: ["wss://hint.invalid"] },
    ),
  inspectServices: async () => ({
    count: await sdk.count.query({ kinds: [1] }),
    following: await sdk.common.follows(),
    loadedProfile: await sdk.common.getProfile(await sdk.identity.getPublicKey()),
    dmDenied: await sdk.dm.messages({}),
    identity: {
      relays: await sdk.identity.getRelays(),
      follows: await sdk.identity.getFollows(),
      profile: await sdk.identity.getProfile(),
      bookmarks: await sdk.identity.getList("bookmarks"),
      muted: await sdk.identity.getMutes(),
      blocked: await sdk.identity.getBlocked(),
      badges: await sdk.identity.getBadges(),
      zaps: await sdk.identity.getZaps(),
    },
    relays: await sdk.outbox.resolveRelays({ pubkey: await sdk.identity.getPublicKey() }),
    resources: await sdk.resource.info(),
    dm: await sdk.dm.status(),
    cvm: await sdk.cvm.discover(),
    lists: (await sdk.lists.supported()).lists.map((entry) => entry.kind),
    text: await (await sdk.resource.bytes("data:text/plain;base64,SGVsbG8=")).text(),
    batch: await Promise.all(
      (await sdk.resource.bytesMany(["data:text/plain;base64,QQ==", "data:text/plain;base64,QkM="])).map(
        (item) => item.blob.text(),
      ),
    ),
    badBatch: await sdk.resource.bytesMany([]).catch((error) => error.message),
    blocked: await sdk.resource.bytes("https://blocked.invalid/image").catch((error) => error.message),
    upload: await sdk.upload.info(),
    invalidStatus: await sdk.upload.status("missing").catch((error) => error.message),
  }),
  open() {
    this.subscription = sdk.outbox.subscribe({ kinds: [1] });
    this.subscription.on("event", (entry) => results.messages.push(entry));
  },
  close() {
    this.subscription.close();
  },
};
</script></body></html>`;

// Build the fixture against Cargo's exact artifacts without adding a public binary or another lockfile.
function compileHost(work) {
  const cargo = execFileSync(
    process.env.CARGO || "cargo",
    ["build", "--locked", "--all-features", "--lib", "--message-format=json-render-diagnostics"],
    { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"], maxBuffer: 32 * 1024 * 1024 },
  );
  const artifacts = new Map();
  for (const line of cargo.trim().split("\n")) {
    const entry = JSON.parse(line);
    if (entry.reason !== "compiler-artifact") continue;
    const library = entry.filenames.find((path) => /\.(rlib|dylib|so|dll)$/.test(path));
    if (library) artifacts.set(entry.target.name, library);
  }
  const executable = join(work, process.platform === "win32" ? "host.exe" : "host");
  const args = ["--edition=2024", join(import.meta.dirname, "host.rs"), "-o", executable];
  const directories = new Set();
  for (const name of ["rustic_applesauce", "async_trait", "futures_util", "serde_json", "tokio"]) {
    const path = artifacts.get(name);
    assert(path, "Cargo did not build " + name);
    args.push("--extern", name + "=" + path);
    directories.add(dirname(path));
  }
  for (const dir of directories) args.push("-L", "dependency=" + dir);
  execFileSync(process.env.RUSTC || "rustc", args, { stdio: "inherit" });
  return executable;
}

// Playwright runs these in the parent window. Kehto supplies the actual injected SDK and port registry.
function deliver(data) {
  const { originRegistry: r } = Kehto;
  if (data.clear) {
    window.frame.removeEventListener("load", window.loaded);
    r.unregister(window.id);
    window.frame.srcdoc = "";
    return true;
  }
  return r.postToNapplet(window.id, data.message);
}

function install(doc) {
  const { originRegistry: r, prepareNappletSrcdoc, denyNappletControllerAccess, denyNappletReferrer } = Kehto;
  const frame = (window.frame = document.createElement("iframe"));
  frame.setAttribute("sandbox", doc.sandbox);
  denyNappletControllerAccess(frame);
  denyNappletReferrer(frame);
  document.body.appendChild(frame);
  const id = (window.id = doc.windowId);
  r.register(frame.contentWindow, id, {
    dTag: "demo",
    aggregateHash: doc.hash,
    permissionPrincipal: { kind: "verified", manifestKey: doc.manifestKey, artifactHash: doc.hash },
  });
  r.setEnvironment(frame.contentWindow, {
    capabilities: { domains: doc.domains },
    services: doc.services,
  });
  window.loads = 0;
  window.loaded = async () => {
    await window.toRust("loaded");
    window.loads++;
  };
  frame.addEventListener("load", window.loaded);
  window.addEventListener("message", (e) => {
    if (
      e.source !== frame.contentWindow ||
      e.origin !== "null" ||
      e.data?.type !== "napplet.hello" ||
      e.ports.length !== 1
    )
      return;
    const port = e.ports[0];
    if (!r.bindPort(id, port)) return port.close();
    port.onmessage = async ({ data }) => {
      // The SDK transfers structured-clone binary values. The native port uses JSON byte arrays.
      if (data.type === "upload.upload") {
        const body = data.request.data;
        const buffer = body instanceof Blob ? await body.arrayBuffer() : body;
        data.request.data = Array.from(new Uint8Array(buffer));
      }
      const accepted = await window.toRust("in", data);
      if (data.type === "shell.ready") window.initialized = accepted;
    };
  });
  frame.srcdoc = prepareNappletSrcdoc(doc.html, { domains: doc.domains });
  return { allow: frame.allow, referrer: frame.referrerPolicy, policy: Kehto.NAPPLET_FRAME_POLICY };
}

async function checkUpload(frame, prompts) {
  const sha256 = createHash("sha256").update("Hello").digest("hex");
  for (const asBlob of [true, false]) {
    const { result, status, updates } = await frame.evaluate(async (asBlob) => {
      const data = asBlob
        ? new Blob(["Hello"], { type: "text/plain" })
        : new TextEncoder().encode("Hello").buffer;
      const result = await window.napplet.upload.upload({
        data,
        mimeType: "text/plain",
        filename: "hello.txt",
      });
      const status = await window.napplet.upload.status(result.uploadId);
      return { result, status, updates: window.results.uploads.splice(0) };
    }, asBlob);
    assert(result.uploadId);
    assert.deepEqual(result, {
      uploadId: result.uploadId,
      rail: "blossom",
      ok: true,
      status: "complete",
      sha256,
      size: 5,
      mimeType: "text/plain",
      url: "https://blossom.invalid/" + sha256,
      fallbackUrls: [],
    });
    assert(status.updatedAt > 0);
    assert.deepEqual(status, { ...result, updatedAt: status.updatedAt });
    assert.deepEqual(updates, [
      {
        uploadId: result.uploadId,
        rail: "blossom",
        ok: true,
        status: "uploading",
        updatedAt: updates[0].updatedAt,
      },
      status,
    ]);
    assert(
      prompts.some(
        (p) =>
          p.prompt === "upload.upload" &&
          p.scopes.includes("https://blossom.invalid") &&
          p.scopes.some((scope) => scope.includes(sha256)),
      ),
    );
  }
}

async function checkReferences(frame, event) {
  const { pubkey, id, kind } = event;
  const relay = "wss://hint.invalid/";
  const relays = [relay];
  const address = { identifier: "資料", kind: 30023, pubkey, relays };
  const cases = [
    [{ type: "npub", hex: pubkey }, nip19.npubEncode(pubkey)],
    [{ type: "note", hex: id }, nip19.noteEncode(id)],
    [{ type: "nprofile", pubkey, relays }, nip19.nprofileEncode({ pubkey, relays })],
    [{ type: "naddr", ...address }, nip19.naddrEncode(address)],
    [
      { type: "nevent", eventId: id, author: pubkey, kind, relays },
      nip19.neventEncode({ id, author: pubkey, kind, relays }),
    ],
    [{ type: "nrelay", relay }, nip19.encodeBytes("nrelay", new TextEncoder().encode(relay))],
  ];
  for (const [input, value] of cases) {
    const { type: nip19Type, ...data } = input;
    const encoded = await frame.evaluate((pointer) => window.napplet.common.encodeNip19(pointer), input);
    assert.deepEqual(encoded, { ok: true, nip19Type, value });
    const decoded = await frame.evaluate((text) => window.napplet.common.decodeNip19(text), value);
    assert.deepEqual(decoded, { ok: true, nip19Type, ...data });
  }
  assert.deepEqual(await frame.evaluate(() => window.napplet.common.encodeNip19({ type: "nsec" })), {
    ok: false,
    error: "unsupported NIP-19 type",
  });
}

test("the Kehto SDK in a sandboxed browser exchanges live messages with the Rust host", async (t) => {
  const work = mkdtempSync(join(tmpdir(), "applesauce-kehto-"));
  t.after(() => rmSync(work, { force: true, recursive: true }));
  const executable = compileHost(work);

  const hash = createHash("sha256").update(html).digest("hex");
  const manifest = finalizeEvent(
    {
      kind: 35129,
      created_at: 1700000000,
      content: "Kehto interoperability",
      tags: [
        ["x", hash],
        ["d", "demo"],
        ["server", "https://artifact.invalid/"],
      ],
    },
    new Uint8Array(32).fill(2),
  );
  const authorKey = new Uint8Array(32).fill(7);
  const event = (kind, tags, content = "") =>
    finalizeEvent({ kind, created_at: 1700000000, tags, content }, authorKey);
  const profile = event(0, [], JSON.stringify({ name: "Ada", display_name: "Ada Example" }));
  const events = [
    profile,
    event(3, [["p", manifest.pubkey]]),
    event(10000, [["p", manifest.pubkey]]),
    event(10003, [["r", "https://reading.invalid/"]]),
  ];
  const { outputFiles } = await build({
    stdin: {
      contents:
        "export {prepareNappletSrcdoc, originRegistry, denyNappletControllerAccess, denyNappletReferrer, NAPPLET_FRAME_POLICY} from '@kehto/shell'",
      resolveDir: import.meta.dirname,
    },
    bundle: true,
    write: false,
    platform: "browser",
    format: "iife",
    globalName: "Kehto",
  });
  const http = createServer((_req, res) => {
    res.setHeader("Content-Type", "text/html");
    res.end('<!doctype html><link rel="icon" href="data:,"><body></body>');
  });
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  const url = "http://127.0.0.1:" + http.address().port + "/";
  const host = spawn(executable, [], { stdio: ["pipe", "pipe", "inherit"] });
  const exited = once(host, "exit");
  let browser,
    page,
    doc,
    seq = 0,
    delivery = Promise.resolve();
  const pending = new Map(),
    incoming = [],
    outgoing = [],
    foreign = [],
    prompts = [],
    intents = [],
    revoked = [],
    failures = [],
    reads = [],
    publications = [];
  const rpc = (op, payload) =>
    new Promise((resolve, reject) => {
      const id = ++seq;
      const timer = setTimeout(() => reject(new Error("host timed out on " + op)), 5000);
      pending.set(id, (result) => {
        clearTimeout(timer);
        pending.delete(id);
        resolve(result);
      });
      host.stdin.write(
        JSON.stringify(op === "mount" ? { seq: id, manifest, html, events } : { seq: id, op, payload }) +
          "\n",
      );
    });
  const capture = (error) => {
    failures.push(String(error));
    console.error(error);
  };
  createInterface({ input: host.stdout }).on("line", (line) => {
    const msg = JSON.parse(line);
    if (msg.ack) pending.get(msg.ack)(msg.result);
    if (msg.install) doc = msg.install;
    if (msg.read) reads.push(msg);
    if (msg.publish) publications.push(msg);
    if (msg.prompt) prompts.push(msg);
    if (msg.intent) intents.push(msg.intent);
    if (msg.revoked) revoked.push(msg.revoked);
    if (msg.message || msg.clear) {
      if (msg.message) outgoing.push(msg.message);
      delivery = delivery
        .then(async () => {
          assert.equal(await page.evaluate(deliver, msg), true);
        })
        .catch(capture);
    }
  });
  async function waitFor(test, label) {
    for (let i = 0; i < 200; i++) {
      if (await test()) return;
      if (failures.length) throw new Error(failures[0]);
      await delay(10);
    }
    throw new Error("Timed out waiting for " + label);
  }
  try {
    browser = await chromium.launch();
    // Bound a stalled SDK request even when its wire protocol has no per-request timeout.
    const timer = setTimeout(() => browser.close(), 60000);
    t.after(() => clearTimeout(timer));
    const context = await browser.newContext({ serviceWorkers: "block" });
    await context.route("**/*", (route) => {
      if (route.request().url() === url) return route.continue();
      foreign.push(route.request().url());
      return route.abort();
    });
    await context.routeWebSocket("**/*", async (socket) => {
      foreign.push(socket.url());
      await socket.close();
    });
    page = await context.newPage();
    page.setDefaultTimeout(5000);
    page.on("pageerror", capture);
    await page.goto(url);
    await page.addScriptTag({ content: outputFiles[0].text });
    await page.exposeBinding("toRust", async ({ frame }, op, payload) => {
      assert.equal(frame, page.mainFrame());
      if (op === "in") incoming.push(payload);
      return rpc(op, payload);
    });
    const result = await rpc("mount");
    assert(result.tamperRejected);
    assert.equal(result.pubkey, getPublicKey(authorKey));
    assert.equal(doc.hash, hash);
    assert.equal(doc.manifestKey, "35129:" + manifest.pubkey + ":demo");
    assert.equal(doc.html, html);
    assert.equal(doc.sandbox, "allow-scripts");
    // Only the frame and its transferred port carry SDK messages to KehtoFramePort::receive.
    const policy = await page.evaluate(install, doc);
    assert.deepEqual(policy, { allow: doc.allow, referrer: doc.referrerPolicy, policy: doc.framePolicy });
    await page.waitForFunction(
      () => window.loads === 1 && window.initialized && Kehto.originRegistry.getPort(window.id) !== undefined,
    );
    assert(await rpc("ready"));
    const app = page.mainFrame().childFrames()[0];
    const info = await app.evaluate(() => window.testApi.inspect());
    assert.equal(info.origin, "null");
    assert.equal(info.referrer, "");
    assert(info.supports);
    assert.deepEqual(info.env, { capabilities: { domains: doc.domains }, services: doc.services });
    assert.deepEqual(info.initialized, info.env);
    assert.deepEqual(info.services.toSorted(), [
      "common",
      "count",
      "cvm",
      "dm",
      "identity",
      "intent",
      "lists",
      "outbox",
      "resource",
      "upload",
    ]);
    assert.equal(info.publicKey, result.pubkey);
    assert.equal(incoming.filter((m) => m.type === "shell.ready").length, 1);
    assert.equal(outgoing.filter((m) => m.type === "shell.init").length, 1);

    const deliveryEvent = {
      sender: "host",
      archetype: "test",
      action: "open",
      convention: "napplet:test/open",
    };
    assert(await rpc("out", { type: "intent.deliver", delivery: deliveryEvent }));
    assert(await rpc("out", { type: "intent.changed", availability: {} }));
    await app.waitForFunction(() => window.results.intents.length === 2);
    assert.deepEqual(intents, [JSON.stringify(deliveryEvent), "barrier"]);
    assert.deepEqual(
      await app.evaluate(() => window.results.intents),
      intents.map((archetype) => ({ available: true, archetype })),
    );
    const denied = await app.evaluate(() => window.testApi.denied());
    assert.equal(denied.error, "User denied");
    assert.equal(denied.ok, false);
    assert.equal((await rpc("state")).published, 0);
    assert(
      prompts.some(
        (p) =>
          p.prompt === "outbox.publish" &&
          !p.allowed &&
          p.artifact === hash &&
          p.scopes.includes("wss://interop.invalid"),
      ),
    );
    await app.evaluate(() => window.testApi.open());
    await waitFor(async () => (await rpc("state")).active === 1, "live registration");
    const note = await rpc("emit", "Rust to JavaScript");
    await app.waitForFunction(() => window.results.messages.length === 1);
    const read = await app.evaluate(() => window.results.messages[0]);
    assert.deepEqual(read.event, note);
    assert(verifyEvent(read.event));
    await app.evaluate(() => window.testApi.close());
    await waitFor(async () => (await rpc("state")).active === 0, "subscription release");
    const extra = await rpc("emit", "after close");
    const query = await app.evaluate(() => window.testApi.query());
    assert.deepEqual(
      query.events.map((entry) => entry.event.id),
      [extra.id, note.id],
    );
    const byId = await app.evaluate((id) => window.napplet.outbox.getEvent(id), note.id);
    assert.deepEqual(byId.result.event, note);
    assert.equal(await app.evaluate(() => window.results.messages.length), 1);
    const sub = incoming.find((m) => m.type === "outbox.subscribe").subId;
    assert.equal(incoming.find((m) => m.type === "outbox.close").subId, sub);
    assert.equal(outgoing.find((m) => m.type === "outbox.closed").subId, sub);
    assert.equal(outgoing.filter((m) => m.type === "outbox.event" && m.subId === sub).length, 1);

    const approved = await app.evaluate(() => window.testApi.permitted());
    assert.equal(approved.ok, true);
    assert(!("error" in approved));
    assert.equal(publications.length, 1);
    assert.deepEqual(publications[0].relays, ["wss://interop.invalid/", "wss://hint.invalid/"]);
    assert.deepEqual(publications[0].publish, approved.event);
    assert(verifyEvent(approved.event));
    await checkReferences(app, approved.event);
    const grants = prompts.filter((p) => p.prompt === "outbox.publish" && p.allowed);
    assert.equal(grants.length, 1);
    assert(
      grants[0].scopes.includes("wss://interop.invalid") && grants[0].scopes.includes("wss://hint.invalid"),
    );
    const services = await app.evaluate(() => window.testApi.inspectServices());
    assert.equal(services.count.count, 17);
    assert.deepEqual(services.following.pubkeys, [manifest.pubkey]);
    assert(verifyEvent(services.loadedProfile.result.event));
    assert.deepEqual(services.loadedProfile.result.event, profile);
    assert.deepEqual(services.identity.profile, services.loadedProfile.profile);
    assert.equal(services.identity.profile.displayName, "Ada Example");
    assert.deepEqual(services.identity.follows, [manifest.pubkey]);
    assert.deepEqual(services.identity.bookmarks, ["https://reading.invalid/"]);
    assert.deepEqual(services.identity.muted, [manifest.pubkey]);
    assert.deepEqual(services.identity.blocked, []);
    assert.deepEqual(services.identity.badges, []);
    assert.deepEqual(services.identity.zaps, []);
    assert.deepEqual(services.identity.relays, {});
    assert.deepEqual(services.dmDenied, { ok: false, error: "unavailable" });
    assert.deepEqual(services.relays, {
      missingAuthors: [result.pubkey],
      relays: ["wss://interop.invalid/"],
      source: "fallback",
    });
    assert(services.resources.schemes.some(({ scheme, enabled }) => scheme === "data" && enabled));
    assert.equal(services.invalidStatus, "unknown upload");
    assert.equal(services.dm.ownerPubkey, result.pubkey);
    assert(services.dm.available);
    assert.deepEqual(services.cvm, []);
    assert(
      reads.some((m) => m.read[0]?.kinds?.join(",") === "11316,11317" && m.relays[0] === "wss://cvm.invalid"),
    );
    assert(services.lists.includes(10003));
    assert.equal(services.text, "Hello");
    assert.deepEqual(services.batch, ["A", "BC"]);
    assert.equal(services.badBatch, "invalid-request");
    assert.equal(services.blocked, "blocked-by-policy");
    assert.deepEqual(services.upload.rails, [{ rail: "blossom", enabled: true }]);
    await checkUpload(app, prompts);
    // Replacement navigation must release even a subscription left open by the app.
    await rpc("logout");
    await app.waitForFunction(() => window.results.changes.includes(""));
    assert.equal(await app.evaluate(() => window.napplet.identity.getPublicKey()), "");
    await app.evaluate(() => window.testApi.open());
    await waitFor(async () => (await rpc("state")).active === 1, "second subscription");
    await page.evaluate(() => {
      window.frame.srcdoc = "<html><body>replacement</body></html>";
    });
    await waitFor(async () => {
      const s = await rpc("state");
      return s.destroyed && !s.registered && s.active === 0;
    }, "revocation");
    await delivery;
    assert.deepEqual(revoked, [doc.windowId]);
    assert.deepEqual(
      await page.evaluate(() => {
        const r = Kehto.originRegistry;
        return {
          spent: r.isSpent(window.frame.contentWindow),
          port: !!r.getPort(window.id),
          post: r.postToNapplet(window.id, { type: "identity.changed", pubkey: "late" }),
        };
      }),
      { spent: true, port: false, post: false },
    );
    assert.equal(await rpc("in", { type: "identity.getPublicKey", id: "stale" }), false);
    assert.equal(await rpc("out", { type: "identity.changed", pubkey: "late" }), false);
    assert.deepEqual(foreign, []);
    assert.deepEqual(failures, []);
    assert(await rpc("stop"));
    const [code] = await exited;
    assert.equal(code, 0);
    t.diagnostic(
      `Chromium ${browser.version()} exchanged ${incoming.length} inbound and ${outgoing.length} outbound envelopes across ${info.services.length} services with zero external requests.`,
    );
  } finally {
    if (host.exitCode === null) host.kill();
    await exited;
    http.close();
    if (browser) await browser.close();
  }
});
