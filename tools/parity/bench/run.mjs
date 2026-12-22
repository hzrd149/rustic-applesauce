import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { arch, cpus, platform, release, tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { from, map, range, reduce, Subject } from "rxjs";
import ts from "typescript";
import { revision, root } from "../inventory/pin.mjs";
import { compile } from "../upstream.mjs";

const { values } = parseArgs({
  options: { upstream: { type: "string" }, smoke: { type: "boolean" }, json: { type: "boolean" } },
});
const w = JSON.parse(readFileSync(join(import.meta.dirname, "workload.json")));
const profile = w.profiles[values.smoke ? "smoke" : "bench"];

async function compileCore(work) {
  const { runtime } = compile(work, ["core"], values.upstream);
  const out = join(runtime, "node_modules/applesauce-core/dist");
  const load = (name) => import(pathToFileURL(join(out, name)));
  const { EventStore } = await load("event-store/event-store.js");
  const { matchFilter, compileFilter } = await load("helpers/filter.js");
  const { defined } = await load("observable/defined.js");
  const { mapEventsToStore } = await load("observable/map-events-to-store.js");
  return { EventStore, matchFilter, compileFilter, defined, mapEventsToStore };
}

function fixture() {
  const hex = (n) => n.toString(16).padStart(64, "0");
  return Array.from({ length: w.event_count }, (_, i) => ({
    id: hex(i + 1),
    pubkey: hex(i % 127 + 1),
    created_at: w.epoch + i * 2053 % w.event_count,
    kind: w.kinds[i % w.kinds.length],
    tags: [["t", "nostr"], ["t", w.languages[i % w.languages.length]], ["t", w.topics[i % w.topics.length]]],
    content: "entry " + i,
    sig: "0".repeat(128),
  }));
}

function measure(name, task, setup = () => undefined) {
  const ns = [];
  for (let i = 0; i < profile.warmup + profile.samples; i++) {
    const state = setup();
    const start = process.hrtime.bigint();
    const checksum = task(state);
    ns.push(Number(process.hrtime.bigint() - start));
    state?.store.dispose();
    assert.equal(checksum, w.checksums[name], `${name} result mismatch`);
  }
  return { checksum: w.checksums[name], ns: ns.slice(profile.warmup) };
}

function runTyped({ EventStore, matchFilter, compileFilter, defined, mapEventsToStore }) {
  const events = fixture();
  const input_sha256 = createHash("sha256").update(JSON.stringify(events)).digest("hex");
  assert.equal(input_sha256, w.input_sha256);
  const compiled = compileFilter(w.filter);
  const idsDigest = (rows) => createHash("sha256").update(rows.map((e) => e.id).join("")).digest("hex");
  assert.equal(idsDigest(events.filter((e) => matchFilter(w.filter, e))), w.matched_ids_sha256);
  assert.equal(idsDigest(events.filter(compiled)), w.matched_ids_sha256);
  function scan(matches) {
    let checksum = 0;
    for (let n = 0; n < w.scan_passes; n++) {
      for (const event of events) if (matches(event)) checksum += event.created_at;
    }
    return checksum;
  }
  function pipeline() {
    let result;
    range(0, w.stream_count).pipe(
      map((i) => i % 3 === 0 ? undefined : i), defined(),
      map((i) => i * 2 + 1), reduce((sum, i) => sum + i, 0),
    ).subscribe((sum) => { result = sum; });
    return result;
  }
  function fanout() {
    const subject = new Subject();
    let result = 0;
    for (let n = 0; n < w.subscribers; n++) {
      subject.pipe(reduce((sum, i) => sum + i + 1, 0)).subscribe((sum) => { result += sum; });
    }
    for (let i = 0; i < w.event_count; i++) subject.next(i);
    subject.complete();
    return result;
  }
  // Fresh instances prevent the upstream event metadata from leaking across inserts.
  const batch = (input = events) => ({ store: new EventStore({ verifyEvent: () => true }), rows: structuredClone(input) });
  function insert({ store, rows }) {
    let checksum = 0;
    for (const event of rows) checksum += store.add(event).created_at;
    return checksum;
  }
  function watched() {
    const state = { ...batch(), received: 0 };
    for (let i = 0; i < events.length; i += w.watch_stride) {
      state.store.event(events[i].id).subscribe((event) => {
        if (event) state.received += (i / w.watch_stride + 1) * (event.created_at - w.epoch + 1);
      });
    }
    return state;
  }
  const pairs = events.flatMap((e) => [e, structuredClone(e)]);
  function deduplicate({ store, rows }) {
    let result;
    from(rows).pipe(
      mapEventsToStore(store, true),
      reduce((sum, event) => sum + event.created_at, 0),
    ).subscribe((sum) => { result = sum; });
    return result;
  }
  const database = batch();
  assert.equal(insert(database), w.checksums.add);
  assert.equal(idsDigest(database.store.getTimeline(w.timeline)), w.timeline_ids_sha256);
  function timeline() {
    let checksum = 0;
    for (let n = 0; n < w.queries; n++) {
      const result = database.store.getTimeline(w.timeline);
      for (let i = 0; i < result.length; i++) checksum += (i + 1) * (result[i].created_at - w.epoch);
    }
    return checksum;
  }

  const results = {
    matchFilter: measure("matchFilter", () => scan((event) => matchFilter(w.filter, event))),
    compileFilter: measure("compileFilter", () => scan(compiled)),
    defined: measure("defined", pipeline),
    subject: measure("subject", fanout),
    add: measure("add", insert, batch),
    event: measure("event", (state) => insert(state) + state.received, watched),
    mapEventsToStore: measure("mapEventsToStore", deduplicate, () => batch(pairs)),
    getTimeline: measure("getTimeline", timeline),
  };
  database.store.dispose();
  return { input_sha256, results };
}

function stats(ns) {
  const sorted = ns.toSorted((a, b) => a - b);
  const quantile = (p) => {
    const i = p * (sorted.length - 1);
    const lo = sorted[Math.floor(i)];
    return (lo + (sorted[Math.ceil(i)] - lo) * (i % 1)) / 1e6;
  };
  return { median_ms: quantile(0.5), q1_ms: quantile(0.25), q3_ms: quantile(0.75), ns };
}

function report(js, rust) {
  const cases = {};
  const labels = {
    matchFilter: `Warm filter matches × ${w.event_count * w.scan_passes}`,
    compileFilter: `Warm precompiled filter matches × ${w.event_count * w.scan_passes}`,
    defined: `Map / defined / map / reduce × ${w.stream_count}`,
    subject: `Subject × ${w.event_count} to ${w.subscribers} subscribers`,
    add: `Store inserts × ${w.event_count}, verification off`,
    event: `Store inserts × ${w.event_count} with ${w.event_count / w.watch_stride} live ID subscriptions`,
    mapEventsToStore: `Stream → store with deduplication × ${2 * w.event_count}, 50% duplicates (Rust clones the cold source)`,
    getTimeline: `Top ${w.timeline[0].limit} timeline × ${w.queries}`,
  };
  for (const run of [js, rust]) {
    assert.equal(run.input_sha256, w.input_sha256);
    assert.deepEqual(Object.keys(run.results).sort(), Object.keys(labels).sort());
  }
  for (const [key, label] of Object.entries(labels)) {
    const typescript = js.results[key];
    const native = rust.results[key];
    assert.equal(typescript.checksum, native.checksum);
    for (const { ns } of [typescript, native]) {
      assert.equal(ns.length, profile.samples);
      assert(ns.every((n) => Number.isSafeInteger(n) && n > 0));
    }
    cases[key] = { label, checksum: native.checksum };
    if (!values.smoke) Object.assign(cases[key], { js: stats(typescript.ns), rust: stats(native.ns) });
  }
  const machine = {
    cpu: cpus()[0].model, os: `${platform()} ${release()} ${arch()}`, node: process.version,
    typescript: ts.version, rxjs: JSON.parse(readFileSync(join(import.meta.dirname, "../package.json"))).dependencies.rxjs,
    rustc: execFileSync("rustc", ["-V"], { cwd: root, encoding: "utf8" }).trim(),
  };
  if (values.json) {
    console.log(JSON.stringify({ revision, machine, workload: w, smoke: !!values.smoke, cases }, null, 2));
  } else if (values.smoke) {
    console.log(`Matched all ${Object.keys(cases).length} checksums against Applesauce ${revision.slice(0, 8)}.`);
  } else {
    console.log(`${machine.cpu} · ${machine.os} · Node ${machine.node} · TypeScript ${machine.typescript} · RxJS ${machine.rxjs} · ${machine.rustc}`);
    console.log(`Median [Q1–Q3] ms per batch, ${profile.samples} samples after ${profile.warmup} warmups. Applesauce ${revision.slice(0, 8)}.`);
    console.log("| Workload | TS (Node) | Rust (release) |\n|---|---:|---:|");
    const format = (stats) => `${stats.median_ms.toFixed(3)} [${stats.q1_ms.toFixed(3)}–${stats.q3_ms.toFixed(3)}]`;
    for (const entry of Object.values(cases)) console.log(`| ${entry.label} | ${format(entry.js)} | ${format(entry.rust)} |`);
  }
}

const work = mkdtempSync(join(tmpdir(), "applesauce-bench-"));
try {
  const upstream = await compileCore(work);
  const rust = execFileSync("cargo", [values.smoke ? "test" : "bench", "--locked", "--bench", "applesauce"], {
    cwd: root, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"],
  });
  report(runTyped(upstream), JSON.parse(rust));
} finally {
  rmSync(work, { recursive: true, force: true });
}
