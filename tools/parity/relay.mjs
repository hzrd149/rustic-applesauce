import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { join } from "node:path";
import { setImmediate } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { Subject, lastValueFrom } from "rxjs";
import { revision } from "./inventory/pin.mjs";

export async function relayTraces(runtime) {
  const local = createRequire(join(runtime, "package.json"));
  const { Relay } = await import(pathToFileURL(local.resolve("applesauce-relay")));
  const url = "ws://localhost/";
  const sent = [];
  let peer;
  class LocalSocket {
    readyState = 0;
    constructor() {
      peer = this;
      queueMicrotask(() => {
        this.readyState = 1;
        this.onopen(new Event("open"));
      });
    }
    send(data) { sent.push(JSON.parse(data)); }
    reply(...frame) { this.onmessage({ data: JSON.stringify(frame) }); }
    close() {
      this.readyState = 3;
      this.onclose({ code: 1000, reason: "", wasClean: true });
    }
  }

  // This trace tests wire routing. Cryptographic verification has separate
  // signed round trips and neither client is asked to verify these messages.
  const note = {
    kind: 1, created_at: 1700000000, tags: [], content: "local",
    pubkey: "33".repeat(32), id: "11".repeat(32), sig: "00".repeat(64),
  };
  const auth = { ...note, kind: 22242, id: "22".repeat(32), content: "", tags: [["challenge", "nonce"]] };
  const relay = new Relay(url, { WebSocket: LocalSocket, keepAlive: 5000 });
  const results = {};
  const watch = (name, source) => {
    const values = results[name] = [];
    return source.subscribe({ next: (v) => values.push(v), complete: () => values.push("complete") });
  };
  try {
    const filters = new Subject();
    const raw = relay.req(filters, { id: "shared" });
    const live = relay.subscription({ kinds: [1] }, { id: "live" });
    assert.equal(peer, undefined);
    const listener = watch("live", live);
    await setImmediate();
    const impossible = { authors: [] };
    const local = watch("emptyReq", relay.req(impossible, { id: "empty" }));
    assert.deepEqual(results.emptyReq.map((m) => m.type), ["OPEN"]);
    watch("emptyRequest", relay.request(impossible));
    watch("emptySync", relay.sync([], impossible));
    watch("emptyNegotiation", relay.negentropy([], impossible));
    results.emptyCount = await lastValueFrom(relay.count(impossible, "empty-count"));
    await setImmediate();
    local.unsubscribe();
    assert.equal(sent.length, 1);
    const first = watch("first", raw);
    filters.next({ kinds: [1] });
    const late = watch("late", raw);
    peer.reply("EVENT", "unrelated", note);
    peer.reply("EVENT", "shared", note);
    filters.next({ kinds: [2] });
    peer.reply("EOSE", "shared");
    first.unsubscribe();
    peer.reply("CLOSED", "shared", "done");
    assert.equal(late.closed, true);

    const finite = watch("finite", relay.request({ kinds: [1] }, { id: "finite" }));
    peer.reply("EVENT", "finite", note);
    peer.reply("EOSE", "finite");
    peer.reply("EVENT", "finite", note);
    assert.equal(finite.closed, true);
    peer.reply("EOSE", "live");
    peer.reply("EVENT", "live", note);

    const count = lastValueFrom(relay.count([impossible, { kinds: [1] }], "total"));
    peer.reply("COUNT", "ignored", { count: 99 });
    peer.reply("COUNT", "total", { count: 1, approximate: false });
    results.count = await count;
    const publish = relay.publish(note);
    peer.reply("OK", auth.id, false, "ignored");
    peer.reply("OK", note.id, true, "saved");
    results.publish = await publish;
    peer.reply("AUTH", "nonce");
    const approval = relay.auth(auth);
    await setImmediate();
    peer.reply("OK", auth.id, true, "identified");
    results.auth = await approval;
    results.authenticatedAs = relay.authenticatedAs;
    listener.unsubscribe();
  } finally {
    relay.close();
  }
  return { revision, url, note, auth, sent, results };
}
