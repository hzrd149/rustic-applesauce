# Project Research Summary

**Project:** Rustic Applesauce (`nostr-streams` v0.1)
**Domain:** Idiomatic Rust, stream-first Nostr WebSocket relay pool
**Researched:** 2026-08-29
**Confidence:** MEDIUM

## Executive Summary

Rustic Applesauce v0.1 should be a small, publishable client-side NIP-01 relay-pool library, not a general Nostr SDK or a Rust-shaped copy of RxJS. Experts build this class of system as layered state machines: immutable domain values and minimal stream contracts at the bottom, one explicitly owned driver per physical connection, typed protocol coordination above transport, and pool/group composition above stable normalized relay identities. Lazy operation streams should represent demand and results; they must never secretly own shared socket I/O.

Keep the existing Tokio/futures/tokio-tungstenite direction and contract the dependency and public-module surface around it. Establish Rust 1.85 as the MSRV, use bounded Tokio channels with typed lag/saturation, make connection epochs and demand leases first-class, and distinguish live subscriptions, finite EOSE-aware requests, and publishing as separate public operations. Build and prove the single-relay lifecycle before adding pool interning and multi-relay aggregation; dynamic groups are the last behavioral layer, not an early abstraction.

The main risks are lifecycle ambiguity, cancellation paths blocked by bounded data queues, stale work crossing reconnect epochs, protocol outcomes being collapsed into generic stream termination, and multi-relay deduplication losing provenance or growing forever. Mitigate them with written behavioral contracts, dedicated cancellation/control paths, epoch-scoped writes, typed per-relay terminal outcomes, bounded operation-scoped deduplication, fake connectors, paused-time state-machine tests, and release tests against Cargo's packaged artifact. Remove deferred stores, models, servers, Unix/JSONL/`nak` transports before stabilizing the v0.1 API.

## Key Findings

### Recommended Stack

The prototype already uses the correct ecosystem axis. The roadmap should focus on minimal features, explicit compatibility, and API boundaries rather than framework replacement. See [STACK.md](./STACK.md) for the full manifest and alternatives analysis.

**Core technologies:**

- Rust edition 2024 with `rust-version = "1.85"`: language and MSRV contract — required by edition 2024 and `tokio-tungstenite` 0.30.
- Tokio 1.53: runtime, bounded channels, timers, and `Notify` — provides the driver, demand, backoff, and deterministic paused-time test primitives; enable granular features, not `full`.
- `futures-util` 0.3.34 and `tokio-stream` 0.1.19: public `Stream`/`Sink` vocabulary and Tokio receiver adapters — idiomatic ecosystem composition without inventing an observable framework.
- `async-stream` 0.3.6: readable operation stream state machines — retain internally without exposing generated concrete types.
- `tokio-tungstenite` 0.30 with rustls WebPKI roots: WebSocket client transport — current Tokio-compatible line with portable `wss://` defaults.
- `url` 2.5.8: validated `RelayUrl` identity — normalization must be typed and tested, never based on raw string manipulation.
- Serde 1.0.229 and `serde_json` 1.0.151: typed NIP-01 wire messages — complete WebSocket text frames need no line codec.

Remove `tokio-util`/codec, `slotmap`, `lru`, `smallvec`, and Criterion when their only consumers are deferred experiments. Do not add a server framework, database, alternate transport, `nostr-sdk`, unbounded channels, or multiple default TLS backends for v0.1.

### Expected Features

The release succeeds only as an end-to-end, demand-driven relay client. See [FEATURES.md](./FEATURES.md) for acceptance scenarios and the complete feature matrix.

**Must have (table stakes):**

- Typed NIP-01 messages and filters, including observable `EVENT`, `OK`, `EOSE`, `CLOSED`, and `NOTICE` semantics.
- One shared connection per normalized relay URL, with invalid endpoints rejected before background work begins.
- Literal lazy demand, explicit driver ownership, idle keep-alive, deterministic shutdown, and cancellation at every await point.
- Reconnect while demand exists, epoch-safe resubscription, and no automatic ambiguous publish replay.
- Separate live subscription, finite EOSE-aware request, and publish APIs with typed per-relay outcomes.
- Static and dynamic relay groups, merged event streams, bounded event-ID deduplication, and retained provenance/terminal status.
- Bounded queues with observable lag/saturation plus connection and operation status visibility.
- A narrow documented crate surface, examples, MSRV/stable CI, changelog, license, metadata, and package validation.

**Should have (competitive):**

- Lazy Rust streams as the operation boundary and explicit demand leases with idle retention.
- Typed preservation of transport, protocol, timeout, lag, shutdown, and relay-rejection signals.
- Dynamic group set-diff behavior that never restarts unchanged relay operations.
- A small explicit finite-request completion policy set with a safe timeout.
- Provenance-preserving deduplication if it does not distort the base stream API.
- An internal deterministic lifecycle harness using fake connectors and paused time.

**Defer (v0.2+):**

- Reactive event store, indexes, model projections, and durable/global deduplication.
- Relay servers, authentication policy, production hosting, alternate Unix/JSONL/`nak` transports, and persistence.
- NIP-42 automation, NIP-11 discovery, COUNT, negentropy, outbox routing, relay health gating, and key management.
- Broad RxJS operator compatibility, production metrics platforms, and public test utilities unless a concrete need emerges.

### Architecture Approach

Use a layered actor-and-stream architecture with strict downward dependencies. Every mutable long-lived resource has exactly one driver; handles expose commands and observations, while operation streams acquire non-clone demand leases and yield typed results. Transport owns sockets, epochs, reconnects, timers, and bounded frame I/O but knows no NIP-01 intent. The coordinator owns REQ/publish registries and replayable subscription intent but no physical reconnect policy. Pool and group layers compose interned relays and must never create their own sockets. See [ARCHITECTURE.md](./ARCHITECTURE.md) for detailed flows and test seams.

**Major components:**

1. Domain and stream contracts — immutable `Event`/`Filter`/ID/`RelayUrl` values, curated stream aliases, and explicit lag/cancellation vocabulary.
2. Managed WebSocket connection — one socket driver with demand leases, idle retention, reconnect/backoff, monotonic epochs, bounded queues, and explicit shutdown.
3. Pure NIP-01 codec and typed operation coordinator — encode/decode frames, route by IDs, register before send, resubscribe once per epoch, and correlate publish acknowledgements.
4. `Relay` and `RelayPool` — stable normalized identity, shared operation namespace, weak interning, defaults, and pool-wide shutdown.
5. `RelayGroup` — snapshot or follow membership, child-operation management, merging, bounded deduplication, provenance, and per-relay outcomes.
6. Narrow public facade — canonical modules, documented contracts, examples, and no deferred experimental exports.

Key patterns are explicit handle/driver pairs, lease-backed demand, epoch-scoped writes with intent-based resubscription, bounded fan-out with explicit loss, weak interning by normalized URL, provenance-preserving bounded deduplication, and capability-specific APIs rather than one giant trait.

### Critical Pitfalls

1. **Ambiguous lazy lifecycle** — define exactly when first poll acquires a non-clone lease and make `Drop` release it synchronously; test construction, polling, cloning, last-drop, and renewed-demand races.
2. **Cancellation coupled to full data queues** — use a dedicated cancellation/control signal, time-bound connect/handshake/close, make cleanup idempotent, and await driver handles during shutdown.
3. **Stale work crossing reconnects** — tag sends and state with monotonic epochs, reject stale commands, replay only active subscription intent once per new epoch, and never silently replay publishes.
4. **Silent fan-out loss or collapsed protocol outcomes** — surface `Lagged`, EOSE, CLOSED, OK, timeout, and per-relay terminal states explicitly; end-of-stream alone must not imply success.
5. **Unsafe pooling and unbounded group state** — normalize before synchronous interning without holding locks across I/O; bound long-lived deduplication and keep provenance and relay failures separate from logical event identity.

## Implications for Roadmap

Based on combined research, use nine phases. This is deliberately more granular than a feature checklist because lifecycle and protocol semantics must be independently proven before aggregation magnifies them.

### Phase 1: Scope Pruning and Green Baseline

**Rationale:** New lifecycle work is unsafe while deferred experiments keep the module graph and tests broken.
**Delivers:** A compiling minimal client crate; removed store/model/server/Unix/JSONL/`nak` surfaces; minimal dependencies; test, Clippy, docs, and packaging scaffold.
**Addresses:** Stable publishable surface and scope control.
**Avoids:** Stabilizing experimental APIs and wasting work fixing code explicitly deferred beyond v0.1.

### Phase 2: Domain and Stream Contracts

**Rationale:** Demand, lag, cancellation, completion, and error contracts must be fixed before transport and groups depend on them.
**Delivers:** Canonical domain values, `RelayUrl` policy draft, minimal stream/source/sender/driver types, bounded fan-out semantics, and black-box lifecycle tests.
**Addresses:** Lazy streams, typed lower-layer signals, bounded queues, and validated configuration.
**Avoids:** Hidden eager demand, silent broadcast lag, ambiguous termination, and an RxJS operator reimplementation.

### Phase 3: Managed WebSocket Lifecycle

**Rationale:** The single-relay physical state machine is the highest-risk dependency for every protocol operation.
**Delivers:** Explicit handle/driver, demand leases, idle keep-alive, cancellable connect/reconnect/backoff with jitter, monotonic epochs, bounded I/O, lifecycle status, and deterministic shutdown.
**Addresses:** Demand-driven connection, reconnect while demand exists, control frames, backpressure, and status visibility.
**Avoids:** Zombie tasks, cancellation blocked behind queues, stale-epoch writes, reconnect storms, and configuration panics.

### Phase 4: Typed NIP-01 Operations

**Rationale:** Protocol outcomes and retry/completion rules must be correct on one relay before pooling or aggregation.
**Delivers:** Pure codec; typed message enums; operation registry; live subscription/resubscription; finite request policy; publish/OK correlation; best-effort CLOSE and typed terminal outcomes.
**Addresses:** NIP-01 table stakes, filters, subscription IDs, EOSE-aware requests, and per-relay publish outcomes.
**Avoids:** Lost response races, EOSE/CLOSED/OK collapsed into generic errors, duplicate publish replay, and semantic rejection retry loops.

### Phase 5: Relay Identity and Pool Interning

**Rationale:** Multi-relay work requires exactly one logical relay and driver per normalized endpoint.
**Delivers:** Final `RelayUrl` normalization contract, stable `Relay`, weak pool cache, concurrency-safe synchronous get-or-create, shared defaults, and pool shutdown.
**Addresses:** One shared connection per normalized URL and explicit resource ownership.
**Avoids:** Raw-URL duplicates, unsafe normalization, async lock contention, duplicate first-access drivers, and dead weak-cache growth.

### Phase 6: Static Multi-Relay Composition

**Rationale:** Fixed membership provides a deterministic setting to define aggregation before membership races are introduced.
**Delivers:** Snapshot groups; merged subscription/request streams; per-operation bounded deduplication; provenance and per-relay terminal outcomes; multi-relay publish results.
**Addresses:** Static groups, event-ID deduplication, partial availability, and deterministic finite completion.
**Avoids:** First-EOSE completion, erased relay failures/provenance, global dedup state, and unbounded live-subscription memory.

### Phase 7: Dynamic Follow Groups

**Rationale:** Dynamic set changes should reuse already-proven relay and static aggregation semantics.
**Delivers:** Revisioned/serialized membership, normalized ordered sets, additions/removals with generation tokens, unchanged-member stability, and churn/leak tests.
**Addresses:** Dynamic relay groups without duplicate work.
**Avoids:** Add/remove races, duplicate child operations, leaked demand, and nondeterministic membership behavior.

### Phase 8: API Stabilization and Documentation

**Rationale:** Public contracts should freeze only after behavioral semantics are demonstrated end to end.
**Delivers:** Curated crate exports, stable extensible error/result types, lifecycle behavior matrix, rustdoc, external-consumer compile tests, and single-/multi-relay examples.
**Addresses:** Idiomatic public API and precise documentation of laziness, loss, retry, completion, and shutdown.
**Avoids:** Exposing channel/transport internals, accidental auto-trait/lifetime commitments, vague claims such as “lossless” or “exactly once,” and deferred modules in rustdoc.

### Phase 9: Release Hardening

**Rationale:** A GSD milestone maps to a semantic release; repository-only success is not completion.
**Delivers:** Rust 1.85 and stable CI, format/Clippy/test/doc gates, package metadata, README, changelog, license, packaged-artifact build/tests, `cargo publish --dry-run`, soak/stress results, and final API audit.
**Addresses:** Publishable v0.1 release criteria.
**Avoids:** Missing packaged files, reliance on ignored workspace artifacts, unknown MSRV, flaky timer tests, and a release whose docs/examples do not compile.

### Phase Ordering Rationale

- Restore a small green crate before designing stable behavior; otherwise deferred code dictates dependencies and public exports.
- Lock stream/demand/cancellation vocabulary before implementing the connection state machine, and prove physical reconnect semantics before adding protocol intent replay.
- Separate transport retries from NIP-01 operation decisions; only then can relay pooling safely reuse connections.
- Build static aggregation before dynamic membership so completion, provenance, deduplication, and partial failure have deterministic semantics.
- Stabilize the public API after implementation semantics, then validate the exact Cargo package as the release artifact.

### Research Flags

Phases likely needing deeper research during planning:

- **Phase 2:** Public stream wrapper shapes and the exact first-poll activation mechanism need API prototyping; Rust pinning/drop behavior can make an otherwise sound contract awkward.
- **Phase 3:** Cancellation topology, reconnect stability reset, jitter, capacity defaults, and optional `tokio-util::CancellationToken` need implementation-specific evaluation and state-machine modeling.
- **Phase 4:** Finite-request result/completion types, machine-readable `CLOSED` reasons, and publish ambiguity need focused NIP-01/API research.
- **Phase 5:** Relay URL equivalence is not defined by NIP-01; the compatibility policy requires an explicit decision and property tests.
- **Phase 6:** Long-lived dedup window, provenance/result ergonomics, and memory budgets need benchmarking and real-relay soak validation.
- **Phase 7:** Membership linearization and event-drain semantics need concurrency design research before implementation.

Phases with standard patterns (skip research-phase):

- **Phase 1:** Scope removal and restoring standard Cargo gates are repository-specific execution work.
- **Phase 8:** Rust public API curation, rustdoc, external examples, and non-exhaustive enum review are established practices once behavioral decisions are fixed.
- **Phase 9:** Cargo packaging, MSRV CI, dry-run publishing, and release metadata follow official documented workflows; use validation rather than more research.

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Stack | MEDIUM | Versions, features, and MSRVs were checked against official docs/manifests and the prototype lockfile; minimal features must still be compiler-audited after scope removal. |
| Features | MEDIUM | NIP-01 behavior and Applesauce inspiration are well supported, but prioritization and several public result-policy choices are project judgments. |
| Architecture | MEDIUM | Tokio and NIP-01 primitives are documented and prototype patterns provide local evidence; the final pool/group API and cancellation topology remain design recommendations. |
| Pitfalls | HIGH | Risks are grounded in official runtime behavior, protocol semantics, and current repository concerns; optional tooling recommendations remain lower confidence. |

**Overall confidence:** MEDIUM

### Gaps to Address

- **Relay URL normalization:** Decide path, empty/trailing slash, query, fragment, userinfo, IDNA, and default-port rules before `RelayUrl` becomes public.
- **Driver ergonomics:** Decide whether high-level pools spawn through an injected spawner or expose a pool driver, while preserving explicit low-level ownership.
- **Operation result types:** Prototype group request/subscription/publish items so provenance and partial terminal outcomes remain usable without turning every event into ceremony.
- **Finite completion policy:** Choose the small v0.1 policy set and safe default timeout; reconcile the “all selected relays terminal” architecture with unreliable/silent relays.
- **Resource defaults:** Queue capacities, concurrent relay/operation limits, backoff values, and live dedup windows require benchmarks and soak tests.
- **Trust boundary:** Decide whether the pool merely transports asserted event IDs or validates identity/signatures; document responsibility explicitly if verification stays above the pool.
- **Cancellation primitive:** Architecture research permits `CancellationToken`, while stack research recommends avoiding a new dependency unless complexity warrants it; resolve during Phase 3 design based on the state machine.

## Sources

### Primary (HIGH confidence)

- [NIP-01 basic protocol](https://github.com/nostr-protocol/nips/blob/master/01.md) — REQ/CLOSE/EVENT/EOSE/OK/CLOSED semantics and connection-scoped subscriptions.
- [Tokio synchronization primitives](https://docs.rs/tokio/latest/tokio/sync/) — bounded `mpsc`, `broadcast`, `watch`, and notification semantics.
- [Tokio `select!`](https://docs.rs/tokio/latest/tokio/macro.select.html) — cancellation safety and fairness requirements.
- [Tokio paused time](https://docs.rs/tokio/latest/tokio/time/fn.pause.html) — deterministic timer testing.
- [`tokio-tungstenite` 0.30](https://docs.rs/tokio-tungstenite/0.30.0/tokio_tungstenite/) — WebSocket `Stream`/`Sink`, features, and Rust 1.85 compatibility.
- [Cargo `rust-version`](https://doc.rust-lang.org/stable/cargo/reference/rust-version.html), [manifest](https://doc.rust-lang.org/cargo/reference/manifest.html), and [publishing](https://doc.rust-lang.org/cargo/reference/publishing.html) guidance — MSRV and release packaging.
- Local project evidence in `.planning/PROJECT.md`, `.planning/codebase/CONCERNS.md`, `.planning/codebase/TESTING.md`, and the current prototype — validated scope and existing architectural seams.

### Secondary (MEDIUM confidence)

- [`futures-util` 0.3.34](https://docs.rs/futures-util/0.3.34/futures_util/) and [stream combinators](https://docs.rs/futures-util/latest/futures_util/stream/trait.StreamExt.html) — ecosystem stream vocabulary and combinator behavior.
- [`tokio-stream` 0.1.19](https://docs.rs/crate/tokio-stream/0.1.19/source/Cargo.toml) — Tokio channel adapters and feature selection.
- [Serde 1.0.229](https://docs.rs/serde/1.0.229/serde/) and [`serde_json` 1.0.151](https://docs.rs/serde_json/1.0.151/serde_json/) — typed JSON protocol support.
- [`url` 2.5.8](https://docs.rs/crate/url/2.5.8/source/Cargo.toml) — parsing and canonical URL representation; application equivalence rules remain a project decision.
- Applesauce relay behavior and local prototype evidence summarized in [FEATURES.md](./FEATURES.md) and [ARCHITECTURE.md](./ARCHITECTURE.md) — behavioral inspiration, not a direct API contract.

### Tertiary (LOW confidence)

- [`cargo-semver-checks`](https://docs.rs/cargo-semver-checks/latest/cargo_semver_checks/) — recommended after a v0.1 baseline exists; value in this repository is not yet validated.
- [Loom](https://docs.rs/loom/latest/loom/) — potentially useful only for small custom atomic/lease primitives, not required for the full Tokio state machine.

---
*Research completed: 2026-08-29*
*Ready for roadmap: yes*
