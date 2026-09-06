# Roadmap: Rustic Applesauce v0.1.0

## Overview

Rustic Applesauce v0.1.0 progresses through five coarse dependency layers: first establish the small, typed stream surface; then prove the demand-driven WebSocket lifecycle; add correct single-relay NIP-01 operations; compose those operations through shared relays and fixed or dynamic groups; and finally validate the exact public package as a publishable semantic release. The reactive event store and all STORE requirements remain deferred to v0.2.

## Phases

- [x] **Phase 1: Stream Contracts and Client Surface** - Establish an inert, bounded, typed stream foundation and remove deferred experimental surfaces. (completed 2026-09-01)
- [ ] **Phase 2: Demand-Driven WebSocket Lifecycle** - Deliver predictable connection demand, reuse, operation-scoped retry, passive backoff, status, control frames, and shutdown.
- [x] **Phase 3: Typed Single-Relay Operations** - Deliver subscription, finite request, and publish streams with explicit NIP-01 outcomes. (completed 2026-09-05)
- [x] **Phase 4: Pool and Multi-Relay Composition** - Share normalized relay connections and compose fixed and dynamic groups without hiding partial outcomes. (completed 2026-09-06)
- [ ] **Phase 5: v0.1.0 Release Validation** - Prove the documented, tested, packaged crate is ready to publish.

## Phase Details

### Phase 1: Stream Contracts and Client Surface

**Goal**: Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Depends on**: Nothing (first phase)
**Requirements**: STRM-01, STRM-02, STRM-03, STRM-04, STRM-05, REL-01, REL-02
**Success Criteria** (what must be TRUE):

  1. A consumer can construct and clone relay operation values without opening a connection, and polling or dropping an operation stream visibly acquires or releases demand.
  2. A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes rather than panics or ambiguous stream termination.
  3. Slow consumers cannot indefinitely block shared work; bounded fan-out loss is surfaced explicitly.
  4. A consumer can stop a driver deterministically from any lifecycle state.
  5. The compiled public crate exposes only the v0.1 client stream, WebSocket, NIP-01 relay, pool, and group surface; deferred store, model, server, Unix, JSONL, and `nak` experiments are absent.

**Plans**: 17/17 plans executed

Plans:

- [x] 01-17-PLAN.md

- [x] 01-13-PLAN.md
- [x] 01-14-PLAN.md
- [x] 01-15-PLAN.md
- [x] 01-16-PLAN.md — Preserve Multiplex open-epoch snapshots and bind REQ startup to the epoch that carries the send.

**Wave 1**

- [x] 01-01-PLAN.md — Trace a lazy single-use operation through demand activation and exact release.

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 01-02-PLAN.md — Define bounded source delivery, explicit lag, strict termination, and typed capacity validation.

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 01-03-PLAN.md — Define synchronous permanent shutdown with awaited driver cleanup.

**Wave 4** *(blocked on Wave 3 completion)*

- [x] 01-04-PLAN.md — Remove the deferred observable-store layer.

**Wave 5** *(blocked on Wave 4 completion)*

- [x] 01-05-PLAN.md — Remove deferred relay server and filesystem/process backends.

**Wave 6** *(blocked on Wave 5 completion)*

- [x] 01-06-PLAN.md — Remove deferred executable and benchmark sources.

**Wave 7** *(blocked on Wave 6 completion)*

- [x] 01-07-PLAN.md — Remove memory indexes and the model registry/test harness.

**Wave 8** *(blocked on Wave 7 completion)*

- [x] 01-08-PLAN.md — Remove remaining model projections and narrow their facade.

**Wave 9** *(blocked on Wave 8 completion)*

- [x] 01-09-PLAN.md — Remove non-client transports and exhaustively type outcomes and setup failures.

**Wave 10** *(blocked on Wave 9 completion)*

- [x] 01-10-PLAN.md — Seal client-only crate and executable registries.

**Wave 11** *(blocked on Wave 10 completion)*

- [x] 01-11-PLAN.md — Rename the package and prune the Cargo build graph.

**Wave 12** *(blocked on Wave 11 completion)*

- [x] 01-12-PLAN.md — Align documentation and execute the exact source/probe audit.

**Wave 16** *(gap closure; blocked on 01-15 completion)*

- [x] 01-16-PLAN.md — Preserve Multiplex open-epoch snapshots and eliminate the REQ startup epoch/send race.

### Phase 2: Demand-Driven WebSocket Lifecycle

**Goal**: Consumers can use a shared finite Nostr WebSocket session whose physical lifetime follows operation demand predictably across idle, failure, operation-scoped reconstruction, and shutdown states.
**Depends on**: Phase 1
**Requirements**: CONN-01, CONN-02, CONN-03, CONN-04, CONN-05, CONN-06, CONN-07
**Success Criteria** (what must be TRUE):

  1. A consumer can connect to a validated `ws://` or `wss://` relay, with the first live demand opening the socket and the last demand starting the configured idle keep-alive before closure.
  2. Demand returning during keep-alive reuses the existing socket, while operation-scoped retry resubscribes through a passive cancellable bounded backoff gate only while demand exists.
  3. A failed session atomically disposes its old observable tree before renewed demand constructs a replacement, so stale commands or emissions cannot cross the boundary without downstream generation identifiers.
  4. A consumer can observe current and changing connection status without creating demand.
  5. Ping, pong, clean close, and deterministic shutdown behave correctly in connecting, backoff, idle, and active states.

**Plans**: 9/9 plans executed (5 executed, 2 gap-closure pending)

Plans:

- [x] 02-08-PLAN.md
- [x] 02-09-PLAN.md

**Wave 1**

- [x] 02-01-PLAN.md — Trace cold WebSocket demand through configurable sharing and keep-alive reset.

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 02-02-PLAN.md — Compose passive construction backoff, focused state, and epoch-free managed lifecycle.

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 02-03-PLAN.md — Complete WebSocket control/teardown semantics and reconcile retained consumers and planning artifacts.

**Wave 4** *(gap closure; blocked on Wave 3 completion)*

- [x] 02-04-PLAN.md — Replace the exported managed path with cold sessions, passive backoff, demand sharing, and bounded close handling.

**Wave 5** *(gap closure; blocked on Wave 4 completion)*

- [x] 02-05-PLAN.md — Remove downstream lifecycle identifiers and migrate the retained relay/demo to finite session ownership.

**Wave 6** *(gap closure; blocked on Wave 5 completion)*

- [x] 02-06-PLAN.md — Bind commands to generic-Shared finite sessions and unify native WebSocket terminal semantics.

**Wave 7** *(gap closure; blocked on Wave 6 completion)*

- [x] 02-07-PLAN.md — Restore active managed and relay regression coverage for the epoch-free finite-session contract.

### Phase 3: Typed Single-Relay Operations

**Goal**: Consumers can subscribe, make finite requests, and publish against one relay with typed routing, completion, retry, and cancellation semantics.
**Depends on**: Phase 2
**Requirements**: NIP1-01, NIP1-02, NIP1-03, NIP1-04, NIP1-05, NIP1-06, NIP1-07
**Success Criteria** (what must be TRUE):

  1. A consumer can encode required client messages and receive decoded, typed `EVENT`, `EOSE`, `CLOSED`, `NOTICE`, and `OK` relay messages routed to the correct operation.
  2. Each fresh live-subscription activation sends exactly one `REQ`; transport loss emits a concrete typed terminal error and ends that activation, consumers opt into a fresh transport and operation tree through public retry or repeat composition, and relay-declared `CLOSED` completes normally without automatic retry.
  3. A finite request emits events and always completes according to its documented EOSE-and-timeout policy, including when the relay is silent.
  4. Publishing a prebuilt event produces a correlated typed acceptance, rejection, timeout, transport, or cancellation outcome and is not ambiguously replayed after reconnect.
  5. Dropping or completing a REQ-based operation promptly releases demand, sends best-effort `CLOSE`, and prevents stale later emissions.

**Plans**: 5/5 plans executed (1 gap-closure plan pending)

Plans:

- [x] 03-04-PLAN.md

**Wave 1**

- [x] 03-01-PLAN.md — Trace inert live subscriptions through typed routing, relay diagnostics, and cleanup.

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 03-02-PLAN.md — Add reusable factory retry/timeout composition and finite requests.

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 03-03-PLAN.md — Deliver typed replay-safe publishing and seal the documented public surface.

**Wave 5** *(gap closure; blocked on Wave 4 completion)*

- [x] 03-05-PLAN.md — Close public REQ validation, finite terminal cleanup, and reply-view exhaustion gaps.

### Phase 4: Pool and Multi-Relay Composition

**Goal**: Consumers can reuse normalized relay connections and run observable, deduplicated operations across fixed or changing relay groups.
**Depends on**: Phase 3
**Requirements**: POOL-01, POOL-02, POOL-03, POOL-04, GRUP-01, GRUP-02, GRUP-03, GRUP-04, GRUP-05, GRUP-06, GRUP-07
**Success Criteria** (what must be TRUE):

  1. Equivalent relay URLs normalize to one stable identity and concurrent lookups return one logical relay backed by one managed connection, before any background work begins.
  2. A consumer can apply pool defaults with per-operation control, remove a relay, and shut down the pool without leaking connections, drivers, timers, or demand.
  3. Fixed groups run subscription, finite request, and publish operations across all members, merge each event ID at most once within a documented bounded scope, and retain relay provenance and per-relay outcomes.
  4. Finite group requests and empty-group operations complete deterministically without waiting forever, while partial relay availability or publish success stays visible.
  5. A changing relay-set stream starts additions once, cancels removals once, leaves unchanged members running, and treats reordered, repeated, or normalization-equivalent URLs as the same membership.

**Plans**: 4/4 plans executed

Plans:
**Wave 1**

- [x] 04-01-PLAN.md — Trace canonical relay identity through one concurrent-safe homogeneous pool and explicit aggregate driver, then complete defaults/removal/shutdown.

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 04-02-PLAN.md — Add reusable shared completion, replay-latest, tagged merge, and bounded selective-deduplication operators.

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 04-03-PLAN.md — Compose fixed and dynamic relay groups with tagged partial outcomes, deterministic completion, churn, timeout, cancellation, and empty behavior.

**Gap Closure** *(blocked on Wave 3 completion)*

- [x] 04-04-PLAN.md — Close the remaining Phase 04 runtime-contract gaps in bounded pool delivery and deterministic composable group-request completion.

### Phase 5: v0.1.0 Release Validation

**Goal**: Consumers can adopt a documented and reproducibly validated `0.1.0` crate whose packaged artifact satisfies its stated lifecycle and compatibility contracts.
**Depends on**: Phase 4
**Requirements**: REL-03, REL-04, REL-05, REL-06, REL-07
**Success Criteria** (what must be TRUE):

  1. Deterministic fake-connector and paused-time tests demonstrate demand, keep-alive, reconnect, cancellation, epochs, backpressure, routing, deduplication, and group churn.
  2. CI passes formatting, warnings-denied Clippy, unit and integration tests, doc tests, the declared MSRV, and current stable Rust.
  3. A consumer can follow compiling single- and multi-relay examples and public rustdoc that explain demand, EOSE, retry, loss, cancellation, and shutdown behavior.
  4. The crate reports semantic version `0.1.0` and includes publication-ready metadata, README, changelog, license, feature policy, and package contents.
  5. The exact packaged crate builds and tests successfully and passes `cargo publish --dry-run`.

**Plans**: TBD

## Progress

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Stream Contracts and Client Surface | 17/17 | Complete    | 2026-09-01 |
| 2. Demand-Driven WebSocket Lifecycle | 9/9 | In Progress|  |
| 3. Typed Single-Relay Operations | 5/5 | Complete    | 2026-09-05 |
| 4. Pool and Multi-Relay Composition | 4/4 | Complete    | 2026-09-06 |
| 5. v0.1.0 Release Validation | 0/TBD | Not started | - |
