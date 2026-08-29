# Architecture Patterns

**Domain:** Idiomatic Rust, stream-first Nostr WebSocket relay pool
**Researched:** 2026-08-29
**Confidence:** MEDIUM (official Tokio, futures-util, and NIP-01 sources; pool-specific design is an evidence-based recommendation)

## Recommended Architecture

Use a layered actor-and-stream architecture. Each long-lived mutable resource has exactly one driver task; public handles are cloneable command/observation capabilities. Streams represent operation results and demand leases, not ownership of shared I/O.

```text
Application / future event-store consumers
                  |
          RelayPool / RelayGroup
       normalize, cache, select, merge
                  |
             Relay instance
     stable URL identity + active operations
                  |
        Typed NIP-01 operation layer
  REQ/CLOSE/EVENT + EOSE/OK/CLOSED routing
                  |
        Managed WebSocket connection
     demand + epoch + reconnect + bounded I/O
                  |
           tokio-tungstenite
```

The dependency direction is strictly downward. Domain values (`Event`, `Filter`, event IDs, normalized relay URLs) are independent of Tokio. Stream primitives know nothing about Nostr. The connection driver knows frames and connection epochs but not subscriptions. Typed NIP-01 operations know protocol intent but not pool membership. Pool and group layers compose stable relay instances without acquiring new transport responsibilities.

### Component Boundaries

| Component | Responsibility | Owns | Must Not Own | Communicates With |
|-----------|----------------|------|--------------|-------------------|
| `event` / domain | Nostr values, matching, ordering, event identity | Immutable values | Runtime, channels, connections | Protocol, dedup, future store |
| `streams` | Minimal aliases/contracts and explicit lag/cancellation vocabulary | No tasks; only reusable types | Connection policy or RxJS-compatible operator catalog | Every async layer |
| WebSocket connection driver | One physical socket, reconnect/backoff, connection epoch, idle timer, bounded write queue, frame fan-out | Socket halves and transport state machine | NIP-01 subscription IDs or filters | Connection handle and connector port |
| Connection handle/lease | Cloneable control and observation capability; demand counted by leases | Lease lifetime only | Driver task or hidden reconnect loop | Driver commands, lifecycle watch, frame stream |
| NIP-01 codec | Pure encode/decode between frames and typed messages | No runtime state | Demand, retries, pooling | Typed operation coordinator |
| Typed operation coordinator | Active REQ/publish registry, per-operation routing, resubscribe once per new epoch, best-effort CLOSE on cancellation | Protocol intent and operation IDs | Physical socket reconnect policy | Connection handle, operation streams |
| `Relay` instance | Stable normalized relay identity, configuration, shared typed coordinator | One logical relay and its operation namespace | Pool membership or group policy | Pool, operations, connection |
| `RelayPool` | URL normalization, relay interning/cache, defaults, shutdown boundary | Map `RelayUrl -> Weak/Arc<RelayInner>` | Group-specific merge state | Relay instances |
| `RelayGroup` | Dynamic set of relay handles; merged/deduplicated request/subscription/publish views | Membership snapshot/watch and per-call aggregation | Connections or duplicate relay instances | Pool relays and caller |
| Future event store | Snapshot/query/change observation and ingestion | Event state/indexes | Relay lifecycle | Consumes the same `Arc<Event>` and explicit stream errors |

### Suggested Module Structure

```text
src/
├── event.rs
├── streams/
│   ├── mod.rs          # curated exports only
│   ├── read.rs         # BoxStream, Source, StreamError
│   ├── write.rs        # Sender/Duplex and bounded send errors
│   ├── multicast.rs    # bounded fan-out/latest state
│   └── driver.rs       # explicit driver future/error
├── transport/
│   ├── mod.rs
│   ├── connection.rs   # state machine, lease, epoch, config
│   └── websocket.rs    # tokio-tungstenite connector/adapter
├── relay/
│   ├── mod.rs
│   ├── message.rs      # NIP-01 wire types and pure codec
│   ├── operation.rs    # request/subscription/publish streams
│   ├── relay.rs        # stable per-URL logical relay
│   ├── pool.rs         # normalization and interning
│   └── group.rs        # dynamic membership and aggregation
└── lib.rs              # narrow public facade
```

Keep current compatibility aliases only temporarily. v0.1 should expose canonical modules rather than make `layered`, `nip01`, or experimental backend names part of the stable architecture.

### Data Flow

#### Lazy subscription

1. `RelayGroup::subscribe(filters)` returns an inert stream/factory-backed operation; construction alone creates no connection demand.
2. First polling creates child operations for the current group membership. Each child obtains a `ConnectionLease`, registers its typed operation intent, subscribes to inbound routing, then requests a send.
3. The lease increments demand. The connection driver opens the socket if needed and publishes `Open { epoch }` through latest-value lifecycle state.
4. The typed coordinator sends one `REQ` for that operation and epoch. On every later `Open { epoch }`, it resends active operation intent at most once for that epoch.
5. Inbound typed `EVENT` values route by subscription ID. The group merges children and deduplicates by event ID while retaining relay provenance separately.
6. Dropping the outer stream drops child streams. Each unregisters intent synchronously and queues a best-effort `CLOSE`; dropping the last lease starts the configurable keep-alive timer. `Drop` must never block or await.

#### Finite EOSE request

Each child request remains active through its relay's `EOSE`, `CLOSED`, cancellation, or terminal failure. The group request completes only when every selected relay reaches a terminal state. Preserve per-relay EOSE/closure results so callers can distinguish “complete,” “partial,” and “lagged”; do not reduce a multi-relay request to a bare stream of events whose clean end is ambiguous.

#### Publish

Publishing registers an acknowledgement waiter keyed by event ID before enqueueing the client `EVENT`. It yields per-relay `OK`, transport failure, timeout, or cancellation outcomes. Do not automatically replay a publish after an ambiguous disconnect: the relay may have accepted the event before the connection failed. If retry is offered later, make it an explicit idempotent policy and treat `duplicate:` acceptance as a typed outcome.

#### Reconnect

The transport driver increments an epoch only after a new physical socket is established. Commands carry the intended epoch and stale commands are rejected. The operation coordinator—not the transport—observes new epochs and recreates protocol state from its active intent registry. This separation prevents the connection layer from learning NIP-01 and makes reconnect tests deterministic.

## Patterns to Follow

### Pattern 1: Explicit Handle/Driver Pair

**What:** Constructors return a cloneable handle plus a single future that owns mutable I/O.

**When:** Any resource has a background loop, reconnection, timers, or exclusive read/write ownership.

**Why:** It makes task ownership and shutdown visible while allowing many operation streams to share one driver.

```rust
pub fn websocket_connection(
  url: RelayUrl,
  config: ConnectionConfig,
) -> (ConnectionHandle, ConnectionDriver);
```

The pool may spawn drivers through an injected `Spawner`/runtime adapter for ergonomic high-level use, but the low-level constructor should retain the explicit pair. This preserves deterministic tests and nonstandard runtime composition.

### Pattern 2: Lease-Backed Demand

**What:** Each actively consumed operation owns a non-clone-surprising demand lease. Demand count transitions drive connect and keep-alive state.

**When:** A shared connection should exist only while useful work exists, with optional idle retention.

**Rules:**

- Creating a `Relay`, group, request value, or unpolled stream does not create demand.
- First poll/explicit subscription activation obtains demand.
- Last lease drop begins keep-alive; new demand cancels that timer without reconnecting.
- Configuration may add an explicit permanent keep-alive lease, rather than special-casing the state machine.

### Pattern 3: Epoch-Scoped Writes and Intent-Based Resubscription

**What:** Physical writes are tagged with the current connection epoch; logical subscriptions retain replayable intent above transport.

**When:** Connections reconnect while logical operation streams remain alive.

**Invariant:** A protocol message prepared for epoch N is never silently written on epoch N+1. Active REQ intent may be re-encoded for N+1; publish intent is not automatically replayed.

### Pattern 4: Bounded Fan-Out with Explicit Loss

**What:** Use bounded `mpsc` for commands, `watch` for current lifecycle/config state, and bounded `broadcast` for independently paced observers.

**When:** Drivers must not be held hostage by one slow consumer.

Tokio broadcast overwrites old retained values and reports `Lagged`; translate that into a public correctness-relevant stream item. Lifecycle belongs in `watch` because only the latest state is authoritative. Do not use `watch` for frames or events because intermediate values may be skipped.

### Pattern 5: Stable Relay Identity and Weak Interning

**What:** Normalize a URL before lookup and return the same logical relay for equivalent spellings. Store weak references in the pool cache so unused relay instances can disappear.

**When:** Groups overlap, membership changes, or callers request the same relay repeatedly.

Normalization must be a pure, tested value-type operation. At minimum: require `ws`/`wss`, lowercase scheme/host, remove default ports, normalize empty path consistently, and reject fragments/userinfo. Do not reorder query parameters or erase paths unless the project explicitly defines those equivalences.

### Pattern 6: Provenance-Preserving Deduplication

**What:** Group aggregation deduplicates events by immutable event ID while preserving which relays delivered them.

**When:** The same event commonly arrives from multiple relays.

Emit the first event promptly; track subsequent relay provenance internally or through a separate metadata signal. Avoid mutating the canonical `Event` merely to attach transport origin. Use `Arc<Event>` at fan-out and store boundaries to make future event-store ingestion cheap.

### Pattern 7: Capability-Specific APIs, Not One Giant Trait

**What:** Keep observation, sending, lifecycle, typed requests, and publishing as narrow traits or concrete handle methods.

**When:** Test fakes, future alternative transports, and read-only consumers need only part of a relay.

Prefer concrete public types plus small internal ports over pervasive generic parameters. Box streams at public dynamic boundaries; use concrete streams internally where it materially improves performance.

## Cancellation and Shutdown Contract

Cancellation has three distinct scopes and should be documented separately:

| Scope | Trigger | Required effect |
|-------|---------|-----------------|
| Operation | Drop stream or cancel token | Unregister intent, best-effort `CLOSE` for REQ, release lease, stop yielding |
| Relay instance | Pool eviction/drop after no strong references | Cancel coordinator and connection driver after outstanding operations end/cancel |
| Pool | Explicit `shutdown()` | Reject new operations, cancel all drivers, await task completion, return aggregated shutdown errors |

Use `CancellationToken` or an equivalent child-token tree for explicit shutdown, but do not rely on token cancellation alone to release demand; the operation guard's `Drop` is the last-resort invariant. Cleanup that requires awaiting belongs to the driver/coordinator command loop.

## Dynamic Group Semantics

A group should have an explicit membership model rather than hide nondeterminism:

- `snapshot()` operations capture current membership once. Recommended default for finite request and publish.
- `follow()` subscriptions react to membership changes: added relays start child subscriptions; removed relays cancel theirs.
- Membership is a normalized ordered set, giving deterministic tests and stable aggregation order.
- Adding an already-present normalized URL is idempotent.
- Group changes are latest state (`watch`) or revisioned snapshots, not lossy incremental broadcast messages; consumers reconcile from the full current set.

This split avoids surprising a finite request with a relay added midway while still supporting long-lived dynamic subscriptions.

## Anti-Patterns to Avoid

### Anti-Pattern 1: RxJS Operator Reimplementation as the Foundation

**What:** Build a broad observable/operator framework before relay semantics.
**Why bad:** Rust `Stream` is single-consumer and poll-driven; RxJS observables are subscription factories with different hot/cold and retry semantics. Mechanical names conceal ownership and cancellation differences.
**Instead:** Keep only primitives justified by relay/store use cases: boxed streams, bounded multicast, latest state, explicit driver, and a few local combinators.

### Anti-Pattern 2: Subscription Streams Owning the Socket Read Loop

**What:** The first subscription to be polled reads the WebSocket directly.
**Why bad:** Multiple subscriptions race for frames, dropping one may kill shared I/O, and reconnect cannot restore all operations.
**Instead:** One connection driver reads every frame; a typed coordinator routes to registered operations.

### Anti-Pattern 3: Replaying Queued Writes After Reconnect

**What:** A buffered command created for an old socket is sent on a new socket.
**Why bad:** It can duplicate publishes and violates ordering assumptions.
**Instead:** Epoch-check writes and recreate only explicitly replayable protocol intent.

### Anti-Pattern 4: Silent Lag or “End Means Success”

**What:** Drop overwritten events or close a stream without a terminal reason.
**Why bad:** Future store consumers cannot distinguish complete history from a partial projection.
**Instead:** Surface lag counts and typed completion/closure/cancellation states.

### Anti-Pattern 5: Group-Owned Connections

**What:** Each group constructs its own connection per URL.
**Why bad:** Overlapping groups duplicate sockets and subscription coordination.
**Instead:** Groups contain pool-interned relay handles only.

### Anti-Pattern 6: Global Event Dedup Cache with Unbounded Lifetime

**What:** Deduplicate every event ever observed by the pool.
**Why bad:** Memory grows without bound and couples unrelated operations.
**Instead:** Deduplicate per group operation; bound by request lifetime or an explicit LRU/time window for infinite subscriptions. A future store can provide durable global identity.

## Test Seams and Correctness Matrix

Inject a `TransportConnector` returning a scripted in-memory `Stream + Sink`, and use Tokio paused time for backoff/keep-alive. Keep codecs pure and property-test round trips separately.

| Seam | Essential tests |
|------|-----------------|
| URL normalizer | Equivalent forms intern once; invalid schemes rejected; meaningful path/query distinctions retained |
| Connection driver | Zero demand stays disconnected; first lease connects; last drop starts timer; renewed demand cancels idle close; backoff resets; shutdown terminates |
| Epoch gate | Old-epoch command rejected after reconnect; no queued publish leaks into new epoch |
| Typed coordinator | Register-before-send avoids response race; active REQ resends once per epoch; dropped op queues CLOSE; CLOSED/EOSE route only to matching ID |
| Backpressure | Full command queue applies caller-visible pressure/error; slow subscriber alone receives lag; other subscribers continue |
| Group merge | Duplicate event IDs emit once; provenance recorded; one relay failure does not erase healthy results; deterministic completion after all relays terminate |
| Dynamic group | Added relay starts only in follow mode; removed relay cancels child; duplicate normalized member is idempotent |
| Publish | Waiter installed before send; OK correlation by event ID; timeout/cancel explicit; ambiguous disconnect does not auto-replay |
| Shutdown | Pool rejects new work, cancels children, awaits drivers, and leaves no task/lease alive |

Add model-based/state-machine tests for demand, connection, reconnect, and shutdown transitions. Property-based sequences are particularly valuable because races arise from interleavings rather than single method calls.

## Sequencing Recommendation

1. **Domain and stream contracts** — freeze `Arc<Event>`, stream error/lag, driver, source/sender, and cancellation vocabulary; remove unused RxJS-shaped operators.
2. **Connection state machine** — prove demand, idle keep-alive, reconnect, epochs, backpressure, and shutdown through an injected connector.
3. **Pure NIP-01 messages/codecs** — validate `REQ`, `CLOSE`, `EVENT`, `EOSE`, `OK`, and `CLOSED` independently of I/O.
4. **Typed operation coordinator** — implement request, subscription, publish, cancellation, and epoch-based resubscription on one relay.
5. **Relay identity and pool interning** — normalize URLs, cache relay instances, define pool shutdown.
6. **Static group aggregation** — merge, deduplicate, preserve provenance and per-relay terminal status.
7. **Dynamic follow groups** — add revisioned membership only after static semantics are stable.
8. **Release facade and examples** — expose the narrow v0.1 API and remove deferred stores/servers/backends from compilation.

This ordering makes every higher layer depend on already-tested lifecycle semantics and leaves the event store able to reuse domain values, bounded change streams, explicit lag, and snapshot-before-follow patterns without depending on WebSockets.

## Scalability Considerations

| Concern | At 100 users/operations | At 10K | At 1M |
|---------|-------------------------|--------|-------|
| Connections | One driver per normalized active relay | Still appropriate; cap concurrently connecting relays | Requires application-level sharding/rate limits, outside v0.1 |
| Subscriptions | Hash map by subscription ID | Same; avoid per-frame scan of all ops | Specialized routing/sharding likely |
| Event fan-out | Clone `Arc<Event>` into bounded broadcast | Tune capacities and expose lag metrics | Dedicated broker/store ingestion architecture |
| Dedup | Per-operation `HashSet<EventId>` | Bounded LRU/time window for live streams | Store-backed/global indexing |
| Group merge | One child stream per member | Limit group size and concurrent relay work | Hierarchical aggregation, outside client-library scope |
| Driver commands | Bounded `mpsc` | Backpressure/timeout policy required | Partition by relay/process |

## Explicit Tradeoffs

| Decision | Benefit | Cost / Accepted Limitation |
|----------|---------|----------------------------|
| One driver per active relay | Clear ownership and serialized socket state | Requires task management and explicit shutdown |
| Bounded lossy observer fan-out | Slow consumers cannot stall network I/O | Consumers must handle lag and possibly restart/request snapshot |
| Boxed public streams | Stable ergonomic API and hidden implementations | Allocation/dynamic dispatch; optimize internally only after measurement |
| Weak relay cache | No permanent growth from transient URLs | Relay identity persists only while a strong handle/operation exists |
| Per-operation dedup | Bounded ownership and no global coupling | Same event can reappear across separate operations |
| No automatic publish replay | Avoids ambiguous duplicate side effects | Callers must explicitly retry uncertain publishes |
| Snapshot finite group membership | Deterministic completion | Newly added relays do not join an in-flight finite request |

## Sources

- [Tokio synchronization primitives](https://docs.rs/tokio/latest/tokio/sync/) — bounded `mpsc`, broadcast fan-out, and latest-value `watch` semantics (MEDIUM confidence via official docs lookup).
- [Tokio broadcast channel](https://docs.rs/tokio/latest/tokio/sync/broadcast/) — bounded retention and explicit receiver lag behavior (MEDIUM confidence via official docs lookup).
- [Tokio-util CancellationToken](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html) — cooperative cancellation and child token API (MEDIUM confidence via official docs lookup).
- [futures-util `select!`](https://docs.rs/futures-util/latest/futures_util/macro.select.html) — polling/fusing requirements for concurrent futures and streams (MEDIUM confidence via official docs lookup).
- [NIP-01 Basic protocol flow](https://github.com/nostr-protocol/nips/blob/master/01.md) — authoritative REQ/CLOSE/EVENT/EOSE/OK/CLOSED semantics (MEDIUM confidence via official source lookup).
- Existing project architecture and prototype tests in `src/streams/`, `src/transport/connection.rs`, and `src/relay/protocol.rs` — local evidence for explicit drivers, demand leases, epochs, bounded fan-out, and typed operations (HIGH confidence for current code behavior).

## Research Gaps

- The exact public URL normalization policy needs a deliberate compatibility decision and tests; NIP-01 does not define relay URL equivalence.
- Group terminal/result types need API prototyping to balance provenance detail against ergonomic event consumption.
- Capacity defaults, backoff defaults, and live-stream dedup window require benchmarks and real-relay soak tests rather than architectural research alone.
- Whether high-level pool constructors spawn internally or require an explicit pool driver should be decided during API design; low-level connection constructors should remain explicit either way.
