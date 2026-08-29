# Feature Landscape

**Domain:** Idiomatic Rust, stream-first Nostr WebSocket relay pool
**Project:** Rustic Applesauce v0.1
**Researched:** 2026-08-29
**Overall confidence:** MEDIUM — protocol facts and Applesauce behavior were checked against current official sources; prioritization is an opinionated synthesis of those sources and the local milestone constraints.

## Scope Principle

v0.1 should be a small but complete client-side NIP-01 relay pool, not a general Nostr SDK. The release succeeds when a caller can lazily consume a typed Rust stream that opens only the required relay connections, survives ordinary disconnects while demand remains, combines results predictably, and releases all work on cancellation. Anything that does not strengthen that end-to-end path should be deferred.

## Table Stakes

Features users of a reusable relay pool will reasonably expect. Missing any release-blocking item makes the pool incomplete or unsafe to compose.

| Feature | Testable behavior | Complexity | v0.1 priority | Notes |
|---------|-------------------|------------|---------------|-------|
| NIP-01 typed wire protocol | Encode client `EVENT`, `REQ`, and `CLOSE`; decode relay `EVENT`, `OK`, `EOSE`, `CLOSED`, and `NOTICE`; correlate operation messages by subscription or event ID | Med | Release-blocking | Preserve protocol outcomes as typed stream values/errors; do not reduce `CLOSED`, rejection reasons, or transport failures to silent completion. |
| NIP-01 filters and domain values | Multiple filters retain NIP-01 OR semantics; filter/value serialization round-trips; subscription IDs are non-empty and no longer than 64 characters | Med | Release-blocking | Existing `Event` and `Filter` work is a base, but the v0.1 public surface and tests must make supported semantics explicit. Cryptographic verification is a separate concern and need not be invented inside the pool. |
| One shared connection per normalized relay URL | Equivalent supported URL spellings resolve to one cached relay handle and one active WebSocket; invalid or unsupported URLs fail before background work starts | Med | Release-blocking | NIP-01 recommends one WebSocket per relay for all subscriptions. URL normalization rules must be documented and tested, including path/query/fragment policy and `ws` versus `wss`. |
| Demand-driven connection lifecycle | Constructing a pool/relay/operation does not connect; first poll/consumer creates demand; concurrent operations share the connection; last dropped demand starts configurable idle keep-alive; new demand cancels idle shutdown | High | Release-blocking | This is the defining resource contract. Tests should use paused Tokio time and a fake connector, not wall-clock sleeps. |
| Explicit driver ownership and shutdown | I/O is owned by an explicit driver future/task; dropping all handles and demand lets it terminate; explicit shutdown rejects new work and completes without leaked tasks | Med | Release-blocking | Keep the existing handle/driver separation. Document who must poll/spawn the driver and what happens when it exits. |
| Reconnect while demand exists | Unexpected close/connect failure retries with a documented bounded exponential schedule (including cap and ideally jitter); loss of all demand cancels connect/backoff immediately; explicit shutdown never reconnects | High | Release-blocking | Retry attempts may be unlimited while genuine subscription demand exists, but waits and state transitions must remain cancellable. Configuration edge cases should be validated, not panic. |
| Live subscription with resubscription | A subscription sends `REQ`, yields matching `EVENT`s, surfaces `EOSE` without completing, terminates on `CLOSED` or caller cancellation, sends best-effort `CLOSE`, and reissues `REQ` after reconnection while demand remains | High | Release-blocking | Distinguish reconnect after transport failure from retry after relay-declared `CLOSED`; the latter should not loop by default. |
| Finite EOSE-aware request | A finite request yields events, tracks EOSE for the participating relays, completes under a documented policy, sends `CLOSE` to still-open REQs, and cannot hang forever when a relay never reaches EOSE | High | Release-blocking | Provide a safe default such as all participating relays EOSE with an overall timeout, or first EOSE followed by a short collection window. Expose policy rather than baking in ambiguous completion. |
| Publishing with per-relay outcomes | Send one event to one or many relays; correlate every `OK` by event ID; preserve accepted, duplicate, rejected, timeout, connection, and cancellation outcomes per relay | High | Release-blocking | Pool publish must not collapse partial success into a single boolean. Define whether `duplicate: ...` with `accepted=true` is success (recommended: yes, while preserving the message). |
| Static and dynamic relay groups | A group can be built from fixed relay URLs and from a changing relay-set stream; additions start operations once, removals cancel their operation, unchanged relays are not restarted | High | Release-blocking | Dynamic membership is central to the stated pool goal. Define empty-group behavior and membership-change effects on finite-request completion. |
| Multi-relay merge and event-ID deduplication | Group request/subscription emits a logical event ID at most once even if received from multiple relays or multiple filters; deterministic tests cover duplicates before and after EOSE and reconnect | Med | Release-blocking | Deduplication should be bounded to the operation lifetime. Do not require a durable event store. Optionally preserve relay provenance through a richer item type or side channel. |
| Cancellation propagation | Dropping an operation stream promptly removes its demand, cancels pending sends/timeouts/retries, sends best-effort `CLOSE` when applicable, and cannot later emit into a reused operation ID | High | Release-blocking | Cancellation is normal control flow, not an error. Epoch/generation checks should prevent stale writes after reconnect. |
| Bounded queues and observable lag/backpressure | All internal command/fan-out queues have documented finite capacities; saturation and receiver lag return typed signals/errors; a slow consumer cannot stall the shared connection indefinitely | High | Release-blocking | Never hide loss behind unbounded buffering or silently discard protocol events. Specify which stream events are lossy and what recovery action callers should take. |
| Connection and operation status visibility | Callers can observe current connection state and typed lifecycle/diagnostic transitions without creating demand; pool/group status identifies the relay URL | Med | Required | Needed to explain reconnecting, lag, closure, and partial availability. A metrics backend is not required. |
| WebSocket control-frame and clean-close handling | Ping/pong and close frames are handled correctly by the transport; clean remote close reconnects only while demand remains | Med | Required | Application-level NIP-01 “ping subscriptions” are not required for v0.1, but the WebSocket transport must remain standards-compliant. |
| Stable, publishable crate surface | Only v0.1 client modules are exported; public items have rustdoc; at least one single-relay and one multi-relay example compile; crate metadata, license, changelog, MSRV, formatting, clippy, tests, and doc tests are automated | Med | Release-blocking | A milestone maps to a semantic release, so packaging is a feature, not cleanup. |

## Differentiators

These are not all required by NIP-01, but they express the project's value over a conventional eager relay client. The first four should ship in v0.1 because they are already part of the product promise.

| Feature | Value proposition | Testable behavior | Complexity | Recommendation |
|---------|-------------------|-------------------|------------|----------------|
| Lazy Rust streams as the operation boundary | Network work follows actual consumption and composes with the Rust async ecosystem | Creating or cloning streams is inert; polling starts work; dropping stops it | High | Ship in v0.1; defining characteristic. |
| Explicit demand leases and idle retention | Makes connection cost and lifetime predictable while avoiding reconnect churn between nearby operations | Demand count follows live consumers; configurable keep-alive retains then closes the shared socket | High | Ship in v0.1. |
| Typed lower-layer signal preservation | Callers can distinguish relay rejection, transport failure, lag, timeout, shutdown, and normal completion | Every failure path maps to a documented enum variant; parent signals are not erased by codecs/groups | Med | Ship in v0.1. |
| Dynamic groups without duplicate work | Relay selection can change reactively without restarting stable members or opening duplicate sockets | Set-diff membership tests prove stable relays retain their operations | High | Ship in v0.1. |
| Explicit finite-request completion policy | Avoids the common ambiguity of “wait for every unreliable relay forever” versus “stop at first EOSE” | Caller can select/document completion rule and timeout; default is deterministic | Med | Ship a small policy set in v0.1; avoid an open-ended policy DSL. |
| Provenance-preserving deduplication | Applications can know where an event was observed while consuming each event only once | First-seen item records relay; optional duplicate observations are available without re-emitting the event | Med | Nice-to-have if it does not complicate the base stream item; otherwise defer provenance while keeping dedupe. |
| Deterministic lifecycle test harness | Makes a notoriously fragile async state machine safe to evolve | Fake connector plus paused time covers every lifecycle transition without live relays | Med | Ship as internal/test support; consider public test utilities later. |
| Selective relay health gating | Lets a group avoid starting work on explicitly unhealthy relays while still reporting why | Policy is opt-in, deterministic, and cannot silently wait forever | Med | Defer unless required by roadmap capacity; status visibility is enough for v0.1. |

## Anti-Features

Features to explicitly not build into v0.1. Their absence protects the relay-pool contract from scope and semantic churn.

| Anti-feature | Why avoid in v0.1 | What to do instead |
|--------------|-------------------|--------------------|
| Direct TypeScript/RxJS API compatibility | It would import foreign ownership, cancellation, and sharing semantics into Rust and freeze accidental names | Match useful observable behavior with `Stream`, futures, RAII guards, typed enums, and explicit drivers. |
| Hidden eager connections or immortal background tasks | They violate demand-driven resource ownership and make tests/shutdown unreliable | Make streams lazy, drivers explicit, and every retry/timer conditional on live demand. |
| Unbounded channels or invisible event loss | Either allows memory growth or corrupts stream semantics under load | Bound queues and surface lag/saturation explicitly. |
| Automatic retry of every `CLOSED`/rejection | Relay-declared policy failures can create hot loops and repeated abuse | Surface the reason and require an explicit caller policy for semantic retry. Reconnect only transport failures by default. |
| One global success boolean for multi-relay publish | It hides partial failure and prevents informed quorum/application policy | Return a per-relay outcome stream/collection with preserved `OK` messages and failures. |
| Durable/global dedupe cache | It recreates an event store, grows without a clear bound, and couples operations across callers | Deduplicate per request/subscription lifetime; let downstream stores handle durable identity. |
| Event store, indexes, projections, or replacement resolution | These are higher-level state semantics and already have a later milestone | Emit typed events; build the central reactive store in v0.2 or later. |
| Relay server, admission policy, TLS termination, rate limiting | Server concerns do not improve the v0.1 client pool and carry substantial security scope | Remove server experiments from the public/compiled v0.1 surface and revisit as a separate milestone. |
| Unix sockets, JSONL, or `nak` transports | Multiple transport semantics weaken the WebSocket lifecycle contract and preserve experimental code | Support Nostr WebSocket relays only; keep future transport abstraction internal where helpful. |
| NIP-42 authentication automation | Authentication introduces signer ownership, challenge replay, identity selection, and retry semantics | Preserve `AUTH`/unknown-message extensibility if cheap, but schedule an explicit authenticated-relay phase. |
| NIP-11 discovery/limit enforcement | Metadata fetching, caching, redirects, and policy negotiation are separate from NIP-01 pooling | Allow caller configuration in v0.1; add discovery only when a concrete requirement needs it. |
| NIP-45 COUNT, NIP-77 negentropy, outbox routing, or relay-list interpretation | Useful ecosystem features, but none is necessary to prove a reliable NIP-01 relay pool | Add after the base request/subscription/publish contracts stabilize. |
| Automatic cryptographic signing or key management | It expands the crate into wallet/account concerns and risks secret-handling mistakes | Accept already-formed events; document validation/signing responsibility or depend on a focused domain crate later. |
| Production observability platform | Metrics exporters, dashboards, tracing schemas, and health services are deployment choices | Expose typed states/errors and optionally `tracing` hooks without committing to an operations stack. |

## Feature Dependencies

```text
Event/filter values
  -> NIP-01 codec and correlated operation IDs
     -> managed single-relay connection
        -> lazy demand + explicit driver + cancellation
           -> reconnect/backoff + epoch-safe sends
              -> live subscription resubscription
              -> finite EOSE-aware request
              -> publish/OK correlation

URL normalization -> relay cache -> one shared connection per endpoint

Single-relay request/subscription/publish
  -> static relay group
     -> group merge + per-operation dedupe + per-relay outcomes
        -> dynamic group membership

Bounded channels -> typed lag/saturation -> stable group semantics under slow consumers

Stable public contracts + deterministic lifecycle tests
  -> documentation/examples/CI/MSRV
     -> publishable v0.1
```

Important ordering constraints:

1. Define stream completion, error, lag, and cancellation contracts before building the group layer; aggregation magnifies ambiguity.
2. Stabilize one-relay reconnect/resubscribe behavior before dynamic groups; otherwise every membership change creates another state-machine variant.
3. Implement finite request and live subscription as distinct public operations even if they share an internal REQ primitive.
4. Add deduplication only after relay provenance and terminal outcomes are represented, so duplicates are removed without losing diagnostic information.

## MVP Recommendation

Prioritize this vertical slice:

1. Normalize/cache a relay URL and expose an inert handle plus explicit driver.
2. Consume a single-relay subscription stream; connect on demand; emit NIP-01 events and EOSE; cancel with `CLOSE`; idle-close after keep-alive.
3. Disconnect and prove reconnect plus resubscribe while demand remains, with cancellable backoff and bounded queues.
4. Add finite EOSE-aware request with a documented timeout/completion policy.
5. Add publish with correlated, typed `OK`/timeout/error outcome.
6. Compose fixed then dynamic relay groups; merge and deduplicate events; preserve per-relay publish and terminal outcomes.
7. Freeze the public surface, remove deferred experimental modules, and meet publishable-release gates.

Defer authentication, relay information, COUNT, negentropy, health probing, outbox routing, persistence, servers, and alternate transports until real requirements can be layered on the stable pool.

## Acceptance Scenarios

These scenarios should become requirements or end-to-end tests rather than remaining prose.

### 1. Laziness and reuse

- Given an empty pool, creating relay, request, subscription, and publish values performs no connect attempt.
- Polling two operations for normalized-equivalent URLs creates exactly one underlying WebSocket.
- Dropping one operation leaves the connection alive for the other.
- Dropping the last demand starts the keep-alive timer; demand arriving before expiry reuses the same connection; expiry closes it once.

### 2. Subscription lifecycle

- Starting a subscription sends one `REQ` with a valid per-connection ID.
- Matching `EVENT`, `EOSE`, and `CLOSED` messages route only to that subscription.
- EOSE is observable but does not end a live subscription.
- Dropping the stream sends best-effort `CLOSE` and releases demand.
- A transport disconnect triggers backoff and exactly one reissued `REQ`; a relay `CLOSED` ends the stream without default retry.

### 3. Finite request

- Events received before and after individual relay EOSE boundaries are handled according to the documented completion policy.
- Duplicate event IDs from filters, relays, or reconnect are emitted once.
- A silent relay cannot prevent completion beyond the configured deadline.
- Completion/cancellation closes outstanding subscriptions and leaves no demand lease or timer behind.

### 4. Publish

- `OK` is correlated by event ID and relay URL.
- Accepted, accepted-duplicate, rejected-with-reason, timeout, disconnected, lagged, and cancelled outcomes remain distinguishable.
- Multi-relay partial success retains every relay outcome and does not report universal success.
- The retry contract is explicit and cannot republish indefinitely after demand/caller cancellation.

### 5. Dynamic groups

- Adding a URL begins one operation on its normalized relay; removing it sends/cancels once.
- Reordering or repeating URLs does not restart work or duplicate connections.
- Stable members survive unrelated set changes.
- Empty groups have documented immediate behavior for request, subscription, and publish.

### 6. Backpressure and shutdown

- Filling an outbound command queue returns a typed saturation error within a bounded time.
- A lagging consumer receives a typed lag signal and does not block fast consumers or the driver.
- Shutdown during connect, backoff, idle wait, active subscription, and pending publish terminates deterministically.

## v0.1 Release Criteria

v0.1 is release-ready only when all of the following are true:

- All table-stakes items marked release-blocking are implemented through the public crate surface.
- The acceptance scenarios above are automated with fake connectors and paused time; a small opt-in live-relay smoke test may supplement but not replace deterministic tests.
- No compiled/public v0.1 module exposes event-store, model, relay-server, Unix transport, JSONL, or `nak` experiments.
- Public lifecycle documentation answers: what creates demand, who drives I/O, when reconnect occurs, what EOSE means, what completes each stream, what dropping does, how lag appears, and how shutdown works.
- Every internal queue is bounded and every saturation/drop behavior is documented and tested.
- No public configuration path panics for ordinary invalid input; setup failures are typed.
- `cargo fmt --check`, clippy with warnings denied, unit/integration tests, and doc tests pass in CI on the declared MSRV and current stable Rust.
- Crate name/metadata, license, README, changelog, semantic version, feature flags, rustdoc, and compiling single-/multi-relay examples are present.
- A final API audit confirms that TypeScript Applesauce influenced behavior only; no RxJS compatibility layer or unnecessary API parity remains.

## Deferred Feature Triggers

| Deferred feature | Reconsider when |
|------------------|-----------------|
| NIP-42 authentication | A milestone owns signer/challenge identity semantics and defines retry/cancellation behavior. |
| NIP-11 information and limits | Publish/subscription requirements need capability discovery or limit-aware preflight. |
| NIP-45 COUNT | Consumers require cheaper counts than event requests and the request correlation abstraction is stable. |
| NIP-77 negentropy | A real event store exists and bidirectional reconciliation semantics can be tested end to end. |
| Outbox/relay-list routing | Relay selection data models exist and dynamic group semantics have proven stable. |
| Ping-based application health checks | Production evidence shows silent half-open sockets are not adequately detected by transport behavior/timeouts. |
| Quorum/threshold publishing | User stories define success thresholds, cancellation of remaining publishes, and result retention. |
| Durable event store | v0.1 streams and dedupe semantics are stable enough to be consumed without adapters being rewritten. |
| Alternate transports/relay server | Separate milestones define security, lifecycle, and protocol differences rather than weakening WebSocket client guarantees. |

## Confidence Assessment

| Area | Confidence | Basis |
|------|------------|-------|
| NIP-01 table stakes | MEDIUM | Current official NIP-01 was inspected directly via web search; provider confidence seam classifies verified web search as MEDIUM. |
| Applesauce behavioral reference | MEDIUM | Current official `applesauce-relay` README and `pool.ts`, `group.ts`, and `relay.ts` were inspected; behavior was cross-checked across source files. |
| v0.1 prioritization | MEDIUM | Strongly constrained by PROJECT.md and current architecture/concerns, but final API ergonomics still require phase design. |
| Deferred-feature boundary | MEDIUM | Aligns with explicit project scope and official Applesauce's broader feature list; future user requirements may change ordering. |

## Sources

- [NIP-01: Basic protocol flow description](https://github.com/nostr-protocol/nips/blob/master/01.md) — official protocol source; current master inspected 2026-08-29. [MEDIUM]
- [Applesauce Relay README](https://github.com/hzrd149/applesauce/tree/master/packages/relay) — official feature inventory and examples; current master inspected 2026-08-29. [MEDIUM]
- [Applesauce `RelayPool`](https://github.com/hzrd149/applesauce/blob/master/packages/relay/src/pool.ts) — official URL normalization/cache, groups, request, subscription, and publish behavior. [MEDIUM]
- [Applesauce `RelayGroup`](https://github.com/hzrd149/applesauce/blob/master/packages/relay/src/group.ts) — official multi-relay completion, merging, retry, and deduplication behavior. [MEDIUM]
- [Applesauce `Relay`](https://github.com/hzrd149/applesauce/blob/master/packages/relay/src/relay.ts) — official keep-alive, reconnect, resubscribe, publish, ping, and typed operation behavior. [MEDIUM]
- Local `.planning/PROJECT.md`, `.planning/codebase/ARCHITECTURE.md`, and `.planning/codebase/CONCERNS.md` — authoritative project intent and prototype evidence; inspected 2026-08-29. [HIGH local-context confidence]

## Research Gaps

- Exact public Rust stream item/error types and completion-policy API require phase-specific design, not ecosystem research.
- URL normalization rules need a written project decision; Applesauce's helper behavior should not be copied blindly.
- Whether provenance accompanies each deduplicated event or is exposed separately remains a product/API choice.
- Publish retry defaults need explicit idempotency and timeout analysis; NIP-01 correlation is clear, but pool policy is not standardized.
- Live interoperability should eventually be checked against a small relay matrix, but deterministic tests must remain the release gate.
