import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { revision as upstream } from "./inventory/pin.mjs";

export async function streamTraces(checkout) {
  const dir = resolve(checkout, "packages/core/src/observable");
  const require = createRequire(import.meta.url);
  const { buildSync } = require("esbuild");
  const rx = require("rxjs/package.json");
  assert.equal(rx.version, "7.8.2");
  const nostrTools = JSON.parse(readFileSync(resolve(dirname(require.resolve("nostr-tools/kinds")), "../../package.json"), "utf8"));
  assert.equal(nostrTools.version, "2.26.1");

  const files = [
    "catch-error-inline", "claim-events", "claim-latest", "combine-latest-by", "combine-latest-by-index",
    "combine-latest-by-key", "combine-latest-by-value", "defined", "map-events-to-store",
    "keyed-router", "map-events-to-timeline", "simple-timeout", "timeout-with-ignore",
    "watch-event-updates", "with-immediate-value",
  ];
  const sources = Object.fromEntries(files.map((file) => [
    file, createHash("sha256").update(readFileSync(join(dir, file + ".ts"))).digest("hex"),
  ]));
  const { outputFiles } = buildSync({
    stdin: {
      contents: [
        'export { BehaviorSubject, EMPTY, NEVER, Subject, concat, defer, finalize, filter, from, map, of, shareReplay, switchMap, take, takeUntil, throwError } from "rxjs";',
        'export { TestScheduler } from "rxjs/testing";',
        ...files.map((file) => 'export * from "./' + file + '.ts";'),
      ].join("\n"),
      resolveDir: dir,
    },
    alias: {
      rxjs: dirname(require.resolve("rxjs/package.json")),
      "nostr-tools/kinds": require.resolve("nostr-tools/kinds"),
      "nostr-tools/pure": require.resolve("nostr-tools/pure"),
      "nostr-tools/utils": require.resolve("nostr-tools/utils"),
    },
    bundle: true,
    format: "esm",
    platform: "node",
    write: false,
    logLevel: "error",
  });
  const {
    TestScheduler, BehaviorSubject, EMPTY, NEVER, Subject, concat, defer, finalize, filter, from, map, of, shareReplay,
    switchMap, take, takeUntil, throwError, catchErrorInline, combineLatestBy, combineLatestByIndex,
    combineLatestByKey, combineLatestByValue, defined, mapEventsToStore, simpleTimeout,
    timeoutWithIgnore, withImmediateValueOrDefault, mapEventsToTimeline, claimEvents, claimLatest,
    KeyedRouter, watchEventsUpdates,
  } = await import("data:text/javascript;base64," + Buffer.from(outputFiles[0].contents).toString("base64"));

  function observe(source) {
    const values = [];
    const subscription = source.subscribe({
      next: (value) => values.push(value),
      error: (error) => values.push({ error: error.message }),
      complete: () => values.push("complete"),
    });
    return { values, subscription };
  }

  const cold = { started: 0, released: 0 };
  const execution = defer(() => {
    cold.started++;
    return from([1, 2, 3]).pipe(
      filter((value) => value % 2 !== 0),
      map((value) => value * 10),
      finalize(() => cold.released++),
    );
  });
  cold.before = cold.started;
  cold.runs = [observe(execution).values, observe(execution).values, observe(execution.pipe(take(1))).values];

  const hot = { started: 0, released: 0 };
  const bus = new Subject();
  const shared = defer(() => {
    hot.started++;
    return bus.pipe(finalize(() => hot.released++));
  }).pipe(shareReplay({ bufferSize: 1, refCount: true }));
  const first = observe(shared);
  bus.next(1);
  const second = observe(shared);
  bus.next(2);
  first.subscription.unsubscribe();
  bus.next(3);
  second.subscription.unsubscribe();
  bus.next(4);
  const resumed = observe(shared);
  bus.next(5);
  bus.complete();
  hot.runs = [first.values, second.values, resumed.values, observe(shared).values];

  const failed = concat(of(7), throwError(() => new Error("relay closed")));
  const errors = observe(failed).values;
  const inline = observe(failed.pipe(catchErrorInline(), map((v) => v instanceof Error ? { error: v.message } : v))).values;
  const thrownValues = [
    { message: "custom" }, "string", { message: [1, null, "two"] }, { message: {} }, { message: null }, null,
  ];
  const inlineThrown = thrownValues.map((value) => ({
    value,
    notifications: observe(throwError(() => value).pipe(
      catchErrorInline(), map((error) => ({ error: error.message })),
    )).values,
  }));

  const route = new Subject();
  const left = new BehaviorSubject(0);
  const right = new BehaviorSubject(10);
  const switched = observe(route.pipe(switchMap((useLeft) => useLeft ? left : right)));
  route.next(true);
  left.next(1);
  route.next(false);
  left.next(2);
  route.complete();
  right.next(11);
  right.complete();

  const switchOrder = [];
  const switches = of(1, 2).pipe(switchMap((value) => {
    switchOrder.push("open " + value);
    return NEVER.pipe(finalize(() => switchOrder.push("close " + value)));
  })).subscribe();
  switches.unsubscribe();
  const until = {
    silent: observe(of(1, 2).pipe(takeUntil(EMPTY))).values,
    emitted: observe(of(1, 2).pipe(takeUntil(of(true)))).values,
    error: observe(of(1, 2).pipe(takeUntil(throwError(() => new Error("failed"))))).values,
  };

  const a = new Subject();
  const immediate = observe(a.pipe(withImmediateValueOrDefault(0), defined()));
  a.next(null);
  a.next(1);
  a.complete();
  const branches = {
    static: observe(of(1, 2).pipe(combineLatestBy([map((n) => n), map((n) => n * 2)]))).values,
    fields: observe(of(1, 2).pipe(combineLatestBy({
      latest: map((n) => n),
      isEven: map((n) => n % 2 === 0),
      str: map((n) => String(n)),
    }))).values,
    indices: observe(of([1, 1], [3, 4], [5], []).pipe(combineLatestByIndex((input, i) => input.pipe(map(n => n * (i + 1)))))).values,
    keys: observe(of({a: 1, bb: 2}, {bb: 3}, {}).pipe(combineLatestByKey((input, key) => input.pipe(map(n => n + key.length))))).values,
    values: observe(of([1, 2, 1], [2, 1], [1], []).pipe(combineLatestByValue(n => of(n * 2)), map(items => [...items]))).values,
  };
  const canonical = new Map();
  const store = {
    add(event) {
      if (event.id === "bad") return null;
      if (!canonical.has(event.id)) canonical.set(event.id, event);
      return canonical.get(event.id);
    },
  };
  const mapped = observe(of(
    {id: "a"}, {id: "a"}, "EOSE", {id: "bad"}, {id: "b"}, "CLOSED",
  ).pipe(mapEventsToStore(store), map((v) => v.id ?? v))).values;
  const asyncMapped = observe(of(
    {id: "a"}, {id: "a"}, "EOSE", {id: "bad"}, {id: "b"}, "CLOSED",
  ).pipe(mapEventsToStore({ add: async (item) => store.add(item) }), map((v) => v.id ?? v))).values;
  await new Promise(setImmediate);

  const old = { id: "a", created_at: 1 };
  const recent = { id: "b", created_at: 2 };
  const sameTime = { id: "c", created_at: 2 };
  const timeline = observe(of(
    old, recent, sameTime, recent, "EOSE",
  ).pipe(mapEventsToTimeline(), map((events) => events.map((e) => e.id)))).values;
  const claims = { batch: [], latest: [] };
  const owner = (log) => ({
    claim: (event) => log.push("+" + event.id),
    removeClaim: (event) => log.push("-" + event.id),
  });
  of([old, old, recent], [recent, sameTime]).pipe(claimEvents(owner(claims.batch))).subscribe();
  of(old, old, recent, undefined, sameTime).pipe(claimLatest(owner(claims.latest))).subscribe();
  const source = new Subject();
  const router = new KeyedRouter(source, (event) => event.id);
  const routed = observe(router.route("a").pipe(map((event) => event.created_at)));
  source.next(old);
  source.next(recent);
  source.next({ ...old, created_at: 3 });
  source.complete();
  const update$ = new Subject();
  const arrays = new Subject();
  const watched = observe(arrays.pipe(
    watchEventsUpdates({ update$ }), map((events) => events.map((event) => event.id)),
  ));
  arrays.next([old]);
  update$.next({ ...old });
  update$.next(old);
  arrays.next([recent]);
  update$.next(old);
  update$.next(recent);
  arrays.complete();
  update$.complete();

  const time = new TestScheduler(assert.deepEqual);
  const ignored = [];
  time.run(({ cold }) => {
    cold("--n--i--i----n|").pipe(
      timeoutWithIgnore({ first: 5, each: 5, ignore: ["i"], with: () => of("t") }),
    ).subscribe({
      next: (v) => ignored.push([time.frame, v]),
      complete: () => ignored.push([time.frame, "complete"]),
    });
  });
  const immediateTimeout = observe(of("ok").pipe(simpleTimeout(10))).values;

  const bursts = [1, 2, 3, 4, 5];
  const capacity = 2;
  const bounded = { capacity, input: bursts, missed: bursts.length - capacity, retained: bursts.slice(-capacity) };
  return {
    upstream,
    sources,
    rxjs: rx.version,
    nostrTools: nostrTools.version,
    implementation: {
      crate: "rx-rust",
      version: "4.0.0",
      feature: "tokio-scheduler",
      criteria: ["shared observers", "drop cancellation", "bounded stream adapters", "virtual time", "catch, timeout, replay"],
      alternatives: ["rxrust@1.0.0-rc.6", "rxr@0.1.11"],
    },
    cold, hot, errors, inline, inlineThrown, switchMap: switched.values, immediate: immediate.values,
    branches, mapped, asyncMapped, ignored, immediateTimeout, bounded, switchOrder, until, timeline, claims,
    routed: routed.values, watched: watched.values,
  };
}
