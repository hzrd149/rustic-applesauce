# Phase 02: Demand-Driven WebSocket Lifecycle - Research

**Researched:** 2026-09-02
**Domain:** Demand-driven asynchronous stream sharing and WebSocket lifecycle
**Confidence:** HIGH

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

#### Cold Socket and Shared Demand
- **D-01:** A physical WebSocket session is a cold, finite, single-session stream. Constructing its specification is inert; subscribing/polling creates one physical connection; close, error, or drop terminates and disposes all session-scoped logic.
- **D-02:** Do not expose or require connection epochs. Retry reconstructs a fresh observable tree by resubscribing, so downstream pipes do not understand upstream connection generations. — **Reversibility:** costly — adding public epochs later would change socket, status, command, and downstream operation contracts.
- **D-03:** Expose a reusable generic equivalent of RxJS `share()` with connector selection plus independently configurable reset-on-error, reset-on-complete, and reset-on-ref-count-zero policies. — **Reversibility:** costly — this becomes a reusable public stream contract consumed by transport and later library layers.
- **D-04:** A shared upstream terminal signal is delivered to current subscribers, its shared state is discarded, and a later subscription may create a fresh upstream session.
- **D-05:** The first subscriber creates upstream demand; additional subscribers share the same session; removal of one subscriber affects only its demand; zero subscribers applies the configured reset policy.

#### Keep-Alive as Share Reset
- **D-06:** Keep-alive is delayed reset-on-ref-count-zero behavior owned by `share`, not a separate lifetime-owning operator.
- **D-07:** Default keep-alive is 60 seconds. A zero duration means immediate upstream teardown and reset.
- **D-08:** New demand before the reset deadline cancels the pending reset and reuses the current physical WebSocket.
- **D-09:** A future `keep_alive(duration)` helper may exist only as ergonomic shorthand for the corresponding `share` configuration; it must not hide a detached driver or independently retain upstream ownership.

#### Retry and Socket-Construction Backoff
- **D-10:** Retry is scoped to an individual relay operation and sits downstream of `share`. A socket failure terminates current subscribers; only operations configured to retry resubscribe, and overlapping renewed demand coalesces through `share`.
- **D-11:** Operation retry timing is deterministic and consumer-configurable; do not add default jitter.
- **D-12:** Provide a composable, stateful socket-construction backoff gate upstream of `share`. It remembers relevant failures and prevents construction of a new cold WebSocket until its deadline, but never initiates a retry itself.
- **D-13:** Subscribing while the gate is cooling down waits cancellably. If all waiting demand disappears, expiration of the timer must not construct a socket.
- **D-14:** Only setup failures, transport failures, and abnormal disconnects advance socket backoff. Normal completion, clean remote close, and demand-driven local teardown do not.
- **D-15:** A successful handshake does not immediately erase accumulated backoff. Reset it only after the connection remains healthy for a consumer-configurable stable interval.

#### Tap-Fed Relay Observability
- **D-16:** Provide a generic Rust equivalent of RxJS `tap()`. Taps inside the observable tree publish selected transitions into relay-owned subjects atomically with the behavior being observed.
- **D-17:** Subscribing to relay-owned state or diagnostic subjects must not subscribe to the socket tree, increment socket demand, start timers, retry, or cause any other upstream side effect.
- **D-18:** Expose focused typed observables rather than one aggregate relay-state object or one universal lifecycle event stream.
- **D-19:** Connection state uses latest-value semantics: a new observer immediately receives the current state and then changes. Other relay observables choose latest, bounded transition-only, replay, or operation-scoped semantics according to the information they carry.
- **D-20:** Public connection state is structural and epoch-free. Connection, backoff, diagnostics, demand, and protocol concerns remain independently observable; exact final type names and the split of fields between connection and backoff state are planner discretion.

#### WebSocket Control and Teardown
- **D-21:** Handle incoming WebSocket `PING` and `PONG` automatically at the socket layer. Do not forward control frames into relay operation streams; typed control-frame activity may be published through tap-fed diagnostics.
- **D-22:** Classify relay-initiated close by WebSocket close code. Normal closure completes the socket stream; protocol, policy, unsupported-data, and abnormal closure produce typed errors retaining the close code and reason.
- **D-23:** Demand-driven local teardown sends `CLOSE`, waits for a bounded consumer-configurable peer response timeout, and then forcibly releases the transport if necessary.
- **D-24:** Expose a composable cold duplex WebSocket primitive and typed frame/error streams. Keep Tokio connector and raw transport machinery private except for internal deterministic test support. — **Reversibility:** costly — this defines the public transport extension boundary for v0.1.

### the agent's Discretion
- Choose Rust names and type shapes for share connectors, immediate/never/delayed reset policies, taps, and the socket-construction backoff gate while preserving the locked semantics.
- Choose bounded subject capacities and private synchronization primitives, with typed lag or loss wherever individual transitions matter.
- Choose the exact default connect timeout, close-handshake timeout, backoff delays, multiplier, maximum delay, and stability interval; every operational value must remain consumer-configurable.
- Decide whether control-frame diagnostics ship in Phase 2 or remain an allowed extension point, provided ping/pong behavior itself is correct and automatic.

### Deferred Ideas (OUT OF SCOPE)
- A `keep_alive(duration)` convenience helper may be added later as shorthand over `share` reset configuration.
- Additional focused relay observables beyond Phase 2 connection/backoff/diagnostic needs should be introduced only when later protocol and pool phases prove their semantics.
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| CONN-01 | Connect to a validated `ws://` or `wss://` Nostr relay endpoint. | Preserve fallible inert validation, then move actual connection into a cold session factory. |
| CONN-02 | First demand opens; final demand begins configurable keep-alive. | Implement ref-counted `share` with delayed reset-on-zero, defaulting to 60 seconds. |
| CONN-03 | Demand during keep-alive reuses the socket. | Cancel the pending reset under the same synchronized share state before creating any new source. |
| CONN-04 | Demand reconnects with cancellable bounded backoff; idle does not. | Reinterpret “reconnects” as retrying operations resubscribing through a passive upstream construction gate; the gate never initiates work. |
| CONN-05 | Stale work cannot cross a reconnect boundary. | Reconcile the old epoch wording by atomic disposal of the complete old session tree before retry creates a new tree; expose no epoch downstream. |
| CONN-06 | Observe status without creating demand. | Feed a latest-value state subject from in-tree taps; state subscriptions never attach to the shared socket. |
| CONN-07 | Correct ping, pong, and clean-close behavior. | Let tungstenite queue automatic control replies, actively drive flush/close, classify peer close codes, and bound local close handshake time. |
</phase_requirements>

## Summary

Phase 02 should be planned as a decomposition, not an incremental extension of the current persistent connection supervisor. The current prototype combines ref-count demand, keep-alive, connector retry, public epochs, commands, status, and WebSocket adaptation in one driver (`Shared`, `ConnectionLease`, `DriverRunner`). Those responsibilities are visible verbatim as `"demand: AtomicUsize"`, `"changed: Notify"`, `"epoch: ConnectionEpoch"`, and `"async fn back_off"`. [VERIFIED: src/transport/connection.rs:454-462,792-799,914-935] The locked design instead requires the composition `cold_websocket -> construction_backoff_gate -> share -> per-operation retry`, with taps publishing passive state on the side. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

The roadmap and requirements use “reconnect” and “epoch” as outcome language, but the context supplies the controlling implementation decision: a failed session terminates, retrying consumers resubscribe, the old tree is dropped before a new one exists, and no public/downstream epoch crosses that boundary. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] Plan CONN-04 as resubscription plus a passive backoff gate, and satisfy CONN-05 with atomic session-tree replacement and tests that stale send handles cannot survive disposal—not with a monotonic public counter. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

The highest-risk implementation areas are share-state linearization, cancellation-safe timer coordination, and WebSocket close driving. Tokio documents that `select!` cancels losing branches, that stream/channel receives are cancellation-safe, but that `Notify::notified()` loses queue position when cancelled; tungstenite documents that reading queues automatic Pong/Close responses and later read/write/flush calls must drive them. [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html] [CITED: https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html] [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html]

**Primary recommendation:** Build and verify the generic `tap`, connector/reset-policy `share`, and passive backoff gate first; then replace the monolithic manager with a cold one-session WebSocket primitive and compose the managed relay surface from those operators.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Demand ref-count and keep-alive | Stream operator layer | Transport | Generic sharing owns reset semantics; transport only supplies a cold source. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Construction cooldown | Stream/operator layer | Transport | The gate delays factory invocation and records transport-class outcomes without initiating retries. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| WebSocket handshake and frames | Transport | Tokio/rustls boundary | The cold session owns one handshake, duplex frame adaptation, and one close lifecycle. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Operation retry | Relay protocol (Phase 3) | Shared transport | Retry eligibility is operation-specific and downstream of `share`; Phase 2 supplies composition support only. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Connection/backoff observation | Relay handle | Stream subjects | In-tree taps write focused subjects; observers are passive. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Ping/Pong/Close | Transport | tungstenite | Control frames are transport semantics and must not reach operation streams. [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html] |

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `tokio` | `1.53.1` | Runtime, synchronization, timers, paused-clock tests | Existing locked dependency; `Cargo.lock` says `name = "tokio"`, `version = "1.53.1"`. [VERIFIED: Cargo.lock:547-562] |
| `futures-util` | `0.3.34` | `Stream`, `Sink`, polling and stream composition | Existing stream vocabulary; lockfile says `name = "futures-util"`, `version = "0.3.34"`. [VERIFIED: Cargo.lock:150-161] |
| `tokio-tungstenite` | `0.30.0` | Tokio WebSocket handshake and async duplex protocol | Existing transport library with rustls; lockfile says `name = "tokio-tungstenite"`, `version = "0.30.0"`. [VERIFIED: Cargo.lock:597-610] |
| `tungstenite` | `0.30.0` (transitive) | WebSocket protocol, control frames, close codes/config | The lockfile says `name = "tungstenite"`, `version = "0.30.0"`. [VERIFIED: Cargo.lock:627-642] |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `tokio-stream` | `0.1.19` | Bounded broadcast/watch receiver adapters | Retain for `Multicast`/`Latest`; lockfile says `name = "tokio-stream"`, `version = "0.1.19"`. [VERIFIED: Cargo.lock:585-595] |
| `async-stream` | `0.3.6` | Express stateful stream adapters | Retain where manual `poll_next` would obscure cancellation/drop semantics. [VERIFIED: Cargo.lock:5-16] |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Existing stack | Add an actor/supervisor crate | Contradicts the locked composable cold-tree design and adds a second lifecycle owner. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Generic in-crate `share` | Transport-specific lease counter | Repeats the monolithic prototype and cannot satisfy the reusable connector/reset-policy contract. [VERIFIED: src/transport/connection.rs:454-477] |

**Installation:** No new external package is needed. Keep the existing `Cargo.toml` dependencies. [VERIFIED: Cargo.toml:9-20]

**Version verification:** `cargo search` returned current registry releases `tokio 1.53.1`, `futures-util 0.3.34`, and `tokio-tungstenite 0.30.0` on 2026-09-02. [VERIFIED: crates.io registry via cargo search]

## Package Legitimacy Audit

No external package installation is recommended, so the Package Legitimacy Gate is not triggered. [VERIFIED: Cargo.toml:9-20]

## Architecture Patterns

### System Architecture Diagram

```text
operation subscription (Phase 3)
        |
        v
operation-scoped retry factory ----------------------+
        |                                             |
        v                                             | resubscribe after eligible failure
shared socket view (bounded, typed loss)              |
        | first/last subscriber changes ref-count     |
        v                                             |
share state node -- delayed reset timer --------------+
        |
        v
construction backoff gate -- cooldown? --> cancellable wait
        |                               `--> no demand: drop, construct nothing
        v
cold WebSocket session factory
        |
        +--> validate/connect --> handshake --> frames/control --> terminal close/error
        |
        `--> tap transitions --> latest connection state / bounded diagnostics
                                      (passive observers; no arrow back upstream)
```

This flow implements the locked observable-tree ownership: only downstream operation demand reaches the physical socket, while observation has no upstream edge. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

### Recommended Project Structure

```text
src/
├── streams/
│   ├── operators.rs       # tap, retry factory, share facade
│   ├── share.rs           # ref-count/reset state machine if operators.rs becomes too large
│   └── multicast.rs       # bounded/latest/replay connector primitives
└── transport/
    ├── connection.rs      # public composed managed relay connection and status
    └── websocket.rs       # cold finite session, private connector, close classification
```

This split follows the current crate boundary where `streams` is the bottom layer and `transport` depends on it. [VERIFIED: src/streams/mod.rs:1-6] Exact new filenames are planner discretion. [ASSUMED]

### Pattern 1: Cold Factory + Atomic Shared Generation

**What:** `share` owns one synchronized optional generation containing connector subject, upstream task/driver ownership, subscriber count, terminal status, and optional reset token/deadline. The first subscription installs exactly one generation; later subscriptions attach to it. Terminal delivery and state discard are ordered under the same state transition. [CITED: https://rxjs.dev/api/operators/ShareConfig]

**When to use:** Any reusable source whose physical work should be shared only while reset policy retains it.

**Planning rule:** Define a concurrency test matrix before choosing mutex/atomics: simultaneous first subscriptions create one source; simultaneous final drop/new subscribe either reuse-before-deadline or create-after-reset, never both; a stale reset timer cannot clear a newer generation. [ASSUMED]

### Pattern 2: Reset Policy as Data

**What:** Model reset-on-error, reset-on-complete, and reset-on-ref-count-zero independently as immediate, never, or delayed/conditional policy; use a connector factory to choose bounded multicast/latest/replay behavior. Official `ShareConfig` defines these controls independently and notifier factories permit delayed/conditional reset. [CITED: https://rxjs.dev/api/operators/ShareConfig]

**When to use:** `reset_on_ref_count_zero = delayed(60s)` is keep-alive; error and completion should deliver terminal state then discard so later demand constructs fresh state per D-04. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

### Pattern 3: Passive Stateful Construction Gate

**What:** A cloneable gate wraps a cold factory, stores failure count/deadline, and delays only a requested construction. It never owns demand or schedules a future construction. Waiting is dropped when subscription demand disappears. Stable-open time resets accumulated backoff; handshake success alone does not. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

**When to use:** Immediately upstream of share, so overlapping retry resubscriptions coalesce and all see the same cooldown policy. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]

### Pattern 4: Tap-Fed Focused Subjects

**What:** `tap` executes synchronous side effects at the exact next/error/complete/drop transition and otherwise preserves the stream unchanged. A latest-value subject backs structural connection state; bounded multicast backs diagnostics where loss must be typed. The current `Latest` implementation already provides `"Reads the current value without subscribing"` and `"Opens an independent view starting from the current value"`. [VERIFIED: src/streams/multicast.rs:120-133]

**When to use:** Publish state without adding a monitoring subscription that changes ref-count or timer behavior.

### Pattern 5: Drive the Closing Handshake

**What:** On local teardown, queue/send `Close`, continue polling/flushing for the peer close, and race that against a configurable timeout; on timeout, drop the transport. Tungstenite explicitly says automatic Close/Pong replies are queued and driven by subsequent read/write/flush calls. [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html]

**When to use:** Every demand-driven local reset, shutdown, and remote-close response.

### Anti-Patterns to Avoid

- **Persistent reconnect loop:** The current `DriverRunner::run` loops from demand through connect/backoff/open and directly reconstructs transport. [VERIFIED: src/transport/connection.rs:807-912] Replace this with terminal cold sessions plus downstream resubscription.
- **Public epoch leakage:** Current public values include `"pub type ConnectionEpoch = u64"` and epoch-bearing state/events. [VERIFIED: src/transport/connection.rs:27-29,104-125,142-159] Remove epoch from the Phase 2 public transport/status contract.
- **Timer creates work:** A delayed reset or cooldown expiration must only change eligibility/state; it must not call the socket factory unless demand is still present. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]
- **Monitoring by subscribing upstream:** It silently creates connection demand and violates D-17. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]
- **Treating Close as an immediate error:** Close code `1000` is normal completion; protocol/policy/data/abnormal categories must retain code and reason. [CITED: https://datatracker.ietf.org/doc/html/rfc6455#section-7.4.1]
- **Assuming `SinkExt::close()` completes the peer handshake by itself:** tokio-tungstenite queues and flushes close, but the client must continue driving until the server closes or the configured timeout wins. [CITED: https://docs.rs/tokio-tungstenite/latest/src/tokio_tungstenite/lib.rs.html]

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| WebSocket framing/masking/control replies | Custom RFC 6455 codec | tungstenite through tokio-tungstenite | It already validates protocol framing and queues automatic Pong/Close responses. [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html] |
| TLS certificate validation | Custom TLS verifier | Existing rustls WebPKI roots feature | `Cargo.toml` enables `"rustls-tls-webpki-roots"`. [VERIFIED: Cargo.toml:14-15] |
| Latest state delivery | Custom subscriber registry | Existing `Latest<T>`/Tokio watch | It retains one current value and gives new observers current-then-change semantics. [VERIFIED: src/streams/multicast.rs:95-147] |
| Bounded fan-out | Custom per-subscriber queues | Existing `Multicast<T>`/Tokio broadcast | It reports `StreamError::Lagged` and does not block sibling consumers. [VERIFIED: src/streams/multicast.rs:17-21,54-93] |
| WebSocket close-code constants | Numeric magic values | tungstenite close-code type and RFC mapping | Reserved/non-sendable codes and semantic categories are protocol-defined. [CITED: https://datatracker.ietf.org/doc/html/rfc6455#section-7.4.1] |

**Key insight:** Hand-rolled lifecycle composition is appropriate here; hand-rolled wire protocol, TLS, buffering, and observation primitives are not.

## Common Pitfalls

### Pitfall 1: Lost wakeup or cancellation in share coordination
**What goes wrong:** Final-drop reset, new demand, and shutdown race; a stale timer resets a live newer session or waiting demand sleeps forever.
**Why it happens:** Tokio `Notify` has a single permit and `notified()` loses fair-queue position when cancelled. [CITED: https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html]
**How to avoid:** Store truth in synchronized state, treat notifications only as wakeups, re-check state before and after creating the wait future, and attach a generation/reset token to delayed actions. [ASSUMED]
**Warning signs:** Tests need arbitrary sleeps, connector attempts occasionally exceed one, or a timer callback acts without revalidating demand.

### Pitfall 2: Conflating operation retry with socket reconnect
**What goes wrong:** Every failure reconstructs the socket even when no operation elected to retry, reproducing an idle reconnecting supervisor.
**Why it happens:** The current loop calls `back_off` and reconnects internally while demand exists. [VERIFIED: src/transport/connection.rs:864-901]
**How to avoid:** Make cold socket errors terminal, keep retry downstream, and make the upstream gate passive.
**Warning signs:** The transport module owns an attempt loop or exposes `retrying: bool`.

### Pitfall 3: Resetting backoff on handshake
**What goes wrong:** Rapid connect/drop flapping always retries at the minimum delay.
**Why it happens:** The prototype resets `attempt = 0` immediately after `Ok(transport)`. [VERIFIED: src/transport/connection.rs:864-870]
**How to avoid:** Start a stability timer at open and reset accumulated failure only if that same session survives through it.
**Warning signs:** A successful handshake directly mutates failure count to zero.

### Pitfall 4: Incorrect control-frame handling
**What goes wrong:** Ping is manually answered twice, queued Pong is never flushed, or Close is surfaced as an application data frame.
**Why it happens:** tungstenite returns control messages while also queueing automatic protocol responses. [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html]
**How to avoid:** Filter Ping/Pong from data, rely on tungstenite's automatic response, and ensure the session loop continues to poll/flush.
**Warning signs:** Relay operations can receive `Ping`/`Pong`, or code constructs a matching Pong for every Ping.

### Pitfall 5: Remote `None` loses close semantics
**What goes wrong:** EOF, clean Close, and abnormal transport loss collapse into one `RemoteClosed(None)` error, as the prototype currently does. [VERIFIED: src/transport/connection.rs:962-973]
**How to avoid:** Record the first received close frame and classify it before stream termination; preserve code/reason in typed errors.
**Warning signs:** Close classification occurs only after `Stream::poll_next` returns `None`.

### Pitfall 6: Unbounded WebSocket messages
**What goes wrong:** A relay can consume excessive memory with a large message before higher protocol validation.
**Why it happens:** Default library capacity is not the same as the project's explicit bounded-resource contract. [CITED: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html]
**How to avoid:** Expose validated configurable message/frame/write-buffer limits and pass them through tungstenite's WebSocket configuration. [ASSUMED]
**Warning signs:** `connect_async` is called without a bounded WebSocket config.

## Code Examples

Verified patterns from official sources, adapted as planning skeletons. Names not already in repository/context are intentionally `[ASSUMED]` until the planner locks them.

### Cancellation-aware lifecycle loop

```rust
// Source: https://docs.rs/tokio/latest/tokio/macro.select.html
loop {
  tokio::select! {
    biased;
    _ = shutdown.cancelled() => break,
    event = socket.next() => { /* classify data/control/terminal */ }
    command = commands.recv() => { /* bounded outbound admission */ }
    _ = &mut reset_sleep, if reset_armed => { /* re-check token and ref-count */ }
  }
}
```

`StreamExt::next`, `mpsc::Receiver::recv`, and watch/broadcast receives are documented cancellation-safe; biased ordering makes shutdown visibly non-starvable. [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html]

### Latest-value passive state

```rust
// Source: existing repository Latest<T> wrapper over tokio::sync::watch
let state = Latest::new(ConnectionState::Dormant);
let observer = state.subscribe(); // current state first; no socket subscription
state.set(ConnectionState::Connecting);
```

The repository's currently defined discrete values are `"Dormant"`, `"Connecting"`, `"Open"`, `"KeepingAlive"`, `"BackingOff"`, `"ShuttingDown"`, and `"Stopped"`; Phase 2 must replace epoch-bearing shapes while the planner chooses the final split. [VERIFIED: src/transport/connection.rs:104-125]

### Close handshake with timeout

```rust
// Source: https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html
let close_result = tokio::time::timeout(close_timeout, async {
  socket.close().await?;
  while let Some(message) = socket.next().await {
    match message {
      Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed) => break,
      _ => continue,
    }
  }
  Ok::<_, tokio_tungstenite::tungstenite::Error>(())
}).await;
```

This is a behavioral skeleton, not a copy-ready API contract; exact error handling must match tokio-tungstenite `0.30.0`. [ASSUMED]

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Persistent managed driver reconnects internally | Cold finite session + downstream retry resubscription | Locked for Phase 2 on 2026-09-02 | Removes hidden retry and public epoch coupling. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Keep-alive owned by connection state machine | Delayed reset-on-ref-count-zero in generic `share` | Locked for Phase 2 on 2026-09-02 | Makes lifetime behavior reusable and composable. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Handshake success resets attempts immediately | Stable-interval success resets gate | Locked for Phase 2 on 2026-09-02 | Prevents fast flapping from defeating backoff. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |
| Close frame converted immediately to generic error | Close-code classification plus driven bounded handshake | Locked for Phase 2 on 2026-09-02 | Distinguishes normal completion from abnormal failure. [CITED: https://datatracker.ietf.org/doc/html/rfc6455#section-7.4.1] |

**Deprecated/outdated:**
- `ConnectionEpoch`, epoch-bearing state/events, `LeaseSendError::StaleEpoch`, and the internal reconnect loop are prototype concepts superseded by D-02/D-10. Their current verbatim names are `"ConnectionEpoch"`, `"StaleEpoch"`, and `"retrying"`. [VERIFIED: src/transport/connection.rs:27-29,142-181]
- The existing `share(source, capacity) -> (Multicast, Driver)` polls one already-created stream and has no ref-count reset policy; it is an implementation reference, not the required contract. [VERIFIED: src/streams/operators.rs:231-251]

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | Split `share` into `streams/share.rs` if `operators.rs` becomes too large. | Project Structure | Low; filename choice only. |
| A2 | Use synchronized generation/reset tokens to linearize delayed reset. | Architecture/Pitfalls | Medium; exact primitive may differ, invariant must remain. |
| A3 | Expose configurable tungstenite message/frame/write-buffer limits in Phase 2. | Pitfalls/Security | Medium; scope may choose safe fixed private defaults instead. |
| A4 | The close-handshake code skeleton matches the desired adapter shape. | Code Examples | Medium; exact 0.30 API/error sequencing needs implementation-time compilation. |

## Open Questions

1. **What exact public type names and state split should be locked?**
   - What we know: focused, typed, epoch-free observables are required. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]
   - What's unclear: whether cooldown details belong in `ConnectionState` or a separate `BackoffState`, and exact connector/reset policy names.
   - Recommendation: lock these in the first API-shape plan before implementation because D-03/D-24 are costly public contracts.

2. **Which close codes count as normal completion beyond `1000`?**
   - What we know: RFC 6455 defines `1000` as normal closure and `1001` as going away; D-22 requires normal versus typed failure classification. [CITED: https://datatracker.ietf.org/doc/html/rfc6455#section-7.4.1]
   - What's unclear: whether remote `1001` is a clean completion or a retry-relevant abnormal disconnect for this library.
   - Recommendation: make the mapping an explicit tested policy table; do not bury it in string conversion.

3. **Do control-frame diagnostics ship now?**
   - What we know: correct automatic Ping/Pong is required; diagnostics are optional planner discretion. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]
   - What's unclear: whether a stable diagnostic event shape is proven enough for v0.1.
   - Recommendation: preserve a private tap point and defer the public diagnostic subject unless a Phase 2 acceptance test needs it.

4. **What default operational values accompany the locked 60-second keep-alive?**
   - What we know: connect timeout, close timeout, delays, multiplier, cap, and stable interval must all be configurable. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md]
   - What's unclear: their default values.
   - Recommendation: retain the prototype's connect/backoff values initially only if documented as compatibility defaults, but separately choose and test a short bounded close timeout and stability interval. [ASSUMED]

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|-------------|-----------|---------|----------|
| Rust compiler | All implementation | ✓ | `rustc 1.95.0` | Any compiler supporting edition 2024. [VERIFIED: local `rustc --version`] |
| Cargo | Build/test | ✓ | `cargo 1.95.0` | — [VERIFIED: local `cargo --version`] |
| Tokio test-util | Paused-clock lifecycle tests | ✓ | `1.53.1` | Real-time tests are not acceptable for deterministic timers. [VERIFIED: Cargo.toml:19-20; Cargo.lock:547-562] |
| Network/TLS | Live relay integration | Available but not required for unit planning | rustls WebPKI roots configured | Fake connector/session tests. [VERIFIED: Cargo.toml:14-15] |

**Missing dependencies with no fallback:** None. [VERIFIED: local environment audit]

**Missing dependencies with fallback:** Live relay availability is not required; fake connectors cover lifecycle deterministically. [VERIFIED: src/transport/connection.rs:1022-1127]

## Project Constraints (from AGENTS.md)

- Use Tokio-based async execution and Nostr WebSockets only for v0.1; demand controls connection lifetime and all internal queues/fan-out remain bounded with observable lag/backpressure. [VERIFIED: AGENTS.md]
- Prefer idiomatic Rust and explicit lifecycle/cancellation semantics over TypeScript API compatibility. [VERIFIED: AGENTS.md]
- Use lowercase `snake_case.rs`, `mod.rs` subsystem boundaries, behavior-statement test names, `new`/`with_<property>` constructors, predicate boolean names, and typed `Error` suffixes. [VERIFIED: AGENTS.md]
- Run `cargo fmt --all`; use two-space rustfmt indentation, trailing commas, and keep Clippy warning-free without broad undocumented `allow` attributes. [VERIFIED: AGENTS.md]
- Keep test imports inside `#[cfg(test)]`; prefer canonical `crate::streams` and `crate::transport` paths. [VERIFIED: AGENTS.md]
- Return typed `Result`; implement `Display` and `Error` for public errors; represent recoverable stream failure as stream items; avoid production `unwrap`. [VERIFIED: AGENTS.md]
- Keep reusable library code free of routine console output and document every public type, field, trait, and function with Rustdoc. [VERIFIED: AGENTS.md]
- Preserve explicit handle/driver ownership, bounded typed delivery, and capability-separated ports. [VERIFIED: AGENTS.md]

## Security Domain

### Applicable ASVS Categories

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no | Relay authentication automation is out of v0.1 scope. [VERIFIED: .planning/REQUIREMENTS.md] |
| V3 Session Management | no | This is a transport lifecycle, not an authenticated web session. [VERIFIED: .planning/REQUIREMENTS.md] |
| V4 Access Control | no | The client library does not make authorization decisions. [VERIFIED: .planning/REQUIREMENTS.md] |
| V5 Input Validation | yes | Validate `ws://`/`wss://` setup, close frames, typed messages, and configured bounds before resource allocation. [CITED: https://owasp.org/www-project-application-security-verification-standard/] |
| V6 Cryptography | yes | Use rustls/WebPKI roots for `wss://`; never implement certificate or crypto verification locally. [VERIFIED: Cargo.toml:14-15] |

### Known Threat Patterns for Rust WebSocket Client

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Malicious/oversized relay frames | Denial of Service | Bounded tungstenite message/frame/write buffers plus bounded downstream fan-out. [CITED: https://cheatsheetseries.owasp.org/cheatsheets/WebSocket_Security_Cheat_Sheet.html] |
| User-controlled relay URL reaches internal services | Information Disclosure / SSRF | Library validates scheme; embedding application must decide host/network allowlisting because arbitrary relay URLs are a product feature. [CITED: https://owasp.org/www-project-api-security/] |
| Invalid TLS peer | Spoofing | rustls certificate validation with WebPKI roots for `wss://`. [VERIFIED: Cargo.toml:14-15] |
| Timer/task retention after demand loss | Denial of Service | Drop waiting futures, token-check delayed resets, and prove zero-demand cooldown expiry creates no socket. [VERIFIED: .planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md] |

## Sources

### Primary (HIGH confidence)
- [Phase 02 CONTEXT.md](./02-CONTEXT.md) — locked product and implementation decisions.
- `src/streams/operators.rs`, `src/streams/multicast.rs`, `src/transport/connection.rs` — current source-of-truth implementation and test assets.
- [Tokio `select!`](https://docs.rs/tokio/latest/tokio/macro.select.html) — cancellation safety and fairness.
- [Tokio `Notify`](https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html) and [watch](https://docs.rs/tokio/latest/tokio/sync/watch/) — wakeup and latest-value semantics.
- [Tungstenite WebSocket](https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocket.html) and [tokio-tungstenite source](https://docs.rs/tokio-tungstenite/latest/src/tokio_tungstenite/lib.rs.html) — automatic control responses and close driving.
- [RFC 6455](https://datatracker.ietf.org/doc/html/rfc6455) — normative Close/Ping/Pong and status codes.
- [Official RxJS ShareConfig](https://rxjs.dev/api/operators/ShareConfig) — connector and independent reset policy reference.

### Secondary (MEDIUM confidence)
- [OWASP ASVS](https://owasp.org/www-project-application-security-verification-standard/) — security control categorization.
- [OWASP WebSocket Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/WebSocket_Security_Cheat_Sheet.html) — resource and message validation guidance.

### Tertiary (LOW confidence)
- None.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — current lockfile, manifest, registry, and official API docs agree.
- Architecture: HIGH — driven primarily by locked context and directly inspected prototype seams.
- Pitfalls: HIGH — confirmed against current code and official Tokio/tungstenite/RFC behavior; exact new Rust type shapes remain planner discretion.

**Research date:** 2026-09-02
**Valid until:** 2026-10-02
