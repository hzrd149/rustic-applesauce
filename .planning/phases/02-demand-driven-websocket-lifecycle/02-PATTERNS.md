# Phase 02: Demand-Driven WebSocket Lifecycle - Pattern Map

**Mapped:** 2026-09-02
**Files analyzed:** 7 new/modified files
**Analogs found:** 7 / 7

## Scope Interpretation

The context explicitly names `src/streams/operators.rs`, `src/streams/multicast.rs`, `src/transport/connection.rs`, `src/streams/mod.rs`, `src/transport/mod.rs`, and `src/lib.rs` as Phase 02 integration points. Research additionally proposes `src/streams/share.rs` (if sharing warrants its own state-machine module) and `src/transport/websocket.rs` for the cold finite WebSocket session. This map treats both proposed files as planner-visible implied files; the planner may keep `share` in `operators.rs`, but should preserve the assignment below.

`src/relay/protocol.rs` remains a Phase 3 semantic owner, but Phase 02 must migrate its transport adapter away from the removed epoch-bearing boundary. The retained WebSocket demo and README likewise require composition/documentation updates, while ROADMAP.md, REQUIREMENTS.md, and Phase 02 COVERAGE.md record requirement reconciliation and source coverage. `Cargo.toml` needs no dependency change.

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|---|---|---|---|---|
| `src/streams/operators.rs` | utility | transform / event-driven | `src/streams/operators.rs` | exact (redesign in place) |
| `src/streams/share.rs` (optional new split) | utility | pub-sub / event-driven | `src/streams/operators.rs` + `src/streams/multicast.rs` | role + flow match |
| `src/streams/multicast.rs` | provider | pub-sub | `src/streams/multicast.rs` | exact (visibility/connector extension) |
| `src/transport/websocket.rs` (new) | service | streaming / request-response | `src/transport/connection.rs` | exact responsibility extracted from prototype |
| `src/transport/connection.rs` | service/provider | event-driven / request-response | `src/transport/connection.rs` | exact (decomposition in place) |
| `src/streams/mod.rs` | config/module facade | transform | `src/streams/mod.rs` | exact |
| `src/transport/mod.rs`, `src/lib.rs` | config/module facade | transform | existing module facades | exact |
| `src/relay/protocol.rs` | adapter/consumer | typed streaming | its existing socket-adapter seam | exact (boundary migration only) |
| `src/demos/relay_websocket.rs` | application composition | request/stream ownership | existing relay WebSocket demo | exact (update in place) |
| `README.md` | public documentation | consumer guidance | existing compiling lifecycle examples and rustdoc links | exact (update in place) |
| `.planning/ROADMAP.md`, `.planning/REQUIREMENTS.md`, Phase 02 `COVERAGE.md` | planning/coverage artifacts | requirement traceability | existing phase sections and Phase 01 coverage artifacts | role + flow match |

Tests should remain colocated under `#[cfg(test)]` in the implementation file. `src/transport/connection.rs` is the closest test analog for paused-clock demand, cancellation, fake connector, and fake transport coverage.

## Pattern Assignments

### `src/streams/operators.rs` (utility, transform/event-driven)

**Analog:** `src/streams/operators.rs`

**Imports and async-generator pattern** (lines 15-18, 197-229):

```rust
use super::{BoxStream, Driver, Multicast, Replay, StreamError};
use async_stream::stream;
use futures_util::{Stream, StreamExt, pin_mut, stream::iter};
use std::pin::Pin;

pub fn retry<F, S, T, E>(mut factory: F, attempts: usize) -> impl Stream<Item = Result<T, E>>
where
  F: FnMut() -> S,
  S: Stream<Item = Result<T, E>>,
{
  stream! {
    let mut remaining = attempts;
    loop {
      let source = factory();
      pin_mut!(source);
      // Poll to terminal failure, then reconstruct from the inert factory.
    }
  }
}
```

Copy the explicit cold-factory contract for retry, the `async_stream::stream!` style, and drop-as-cancellation behavior from `switch_map` (lines 134-189). Add `tap` as a transparent wrapper that invokes synchronous callbacks at item/error/complete/drop boundaries. Redesign `share` around a cold factory and independently configurable reset policies; do not copy the current eager-source API unchanged.

**Current share seam to replace** (lines 231-251):

```rust
pub fn share<S>(source: S, capacity: usize) -> (Multicast<S::Item>, Driver)
where
  S: Stream + Send + 'static,
  S::Item: Clone + Send + 'static,
{
  let shared = Multicast::new(capacity);
  let sink = shared.clone();
  let driver: Driver = Box::pin(async move {
    pin_mut!(source);
    while let Some(value) = source.next().await {
      sink.send(value);
    }
    Ok(())
  });
  (shared, driver)
}
```

Preserve the explicit ownership principle (no detached task), but replace the one-created-stream behavior with first-demand construction, ref counting, connector selection, and reset-on-error/complete/ref-count-zero policies. A delayed zero-ref reset must carry a generation/reset token and re-check synchronized state before clearing anything.

**Testing pattern** (lines 408-448): use behavior-statement `#[tokio::test]` names, atomics to count factory calls, bounded channels for controllable sources, and `timeout` only to prove inertness. New timer behavior should use `#[tokio::test(start_paused = true)]` plus `tokio::time::advance`, following the transport tests.

---

### `src/streams/share.rs` (optional utility split, pub-sub/event-driven)

**Analogs:** `src/streams/operators.rs`, `src/streams/multicast.rs`, `src/streams/driver.rs`

If extracted, copy module docs/import style from `operators.rs` lines 1-18 and keep the public facade re-export in `streams/mod.rs`. The synchronized generation should compose existing subjects rather than implement another subscriber registry.

**Bounded connector contract** (`src/streams/multicast.rs` lines 37-93):

```rust
pub struct Multicast<T> {
  sender: broadcast::Sender<T>,
}

impl<T: Clone + Send + 'static> Multicast<T> {
  pub fn try_new(capacity: usize) -> Result<Self, CapacityError> {
    let capacity = Capacity::new(capacity)?;
    let (sender, _) = broadcast::channel(capacity.get());
    Ok(Self { sender })
  }

  pub fn subscribe(&self) -> BoxStream<Result<T, StreamError>> {
    Box::pin(BroadcastStream::new(self.sender.subscribe()).map(|value| value.map_err(lag)))
  }
}
```

**Cancellation/wakeup pattern** (`src/streams/driver.rs` lines 97-109):

```rust
pub async fn cancelled(&self) {
  loop {
    if self.is_shutdown() {
      return;
    }
    let changed = self.shared.changed.notified();
    if self.is_shutdown() {
      return;
    }
    changed.await;
  }
}
```

Treat `Notify` only as a wakeup: state is authoritative and must be checked before and after constructing the notification future. For delayed reset, additionally validate a generation token after the timer fires.

---

### `src/streams/multicast.rs` (provider, pub-sub)

**Analog:** `src/streams/multicast.rs`

Reuse the three subject semantics already documented at lines 9-21: `Multicast` for bounded transition-only diagnostics, `Latest` for connection state, and `Replay` only where replay depth is part of the information contract.

**Latest-value passive observation** (lines 95-147):

```rust
pub struct Latest<T> {
  sender: Arc<watch::Sender<T>>,
}

impl<T: Clone + Send + Sync + 'static> Latest<T> {
  pub fn new(initial: T) -> Self {
    Self { sender: Arc::new(watch::Sender::new(initial)) }
  }

  pub fn set(&self, value: T) -> T {
    self.sender.send_replace(value)
  }

  pub fn get(&self) -> T {
    self.sender.borrow().clone()
  }

  pub fn subscribe(&self) -> BoxStream<T> {
    Box::pin(WatchStream::new(self.sender.subscribe()))
  }
}
```

This is the direct pattern for epoch-free connection state. State observation must only subscribe to this subject; it must never subscribe to `share`, change ref count, or arm a timer. If these types become public connector choices, retain fallible capacity validation (`try_new`) and typed `StreamError::Lagged` mapping at lines 31-35 and 54-93.

---

### `src/transport/websocket.rs` (new service, streaming/request-response)

**Analog:** the WebSocket adapter portion of `src/transport/connection.rs`.

**Imports and private connector boundary** (lines 10-23, 333-376):

```rust
use futures_util::{Future, Sink, SinkExt, Stream, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

trait FrameTransport:
  Stream<Item = Result<SocketFrame, ConnectionError>>
  + Sink<SocketFrame, Error = ConnectionError>
  + Send
  + Unpin
{}
```

Keep `TransportConnector`, `BoxTransport`, Tokio connector, and raw transport private except for a `#[cfg(test)]` seam. The public boundary is an inert validated cold duplex specification/session factory.

**Frame adaptation and control filtering** (lines 378-443):

```rust
match Pin::new(&mut self.socket).poll_next(cx) {
  Poll::Ready(Some(Ok(Message::Text(text)))) =>
    return Poll::Ready(Some(Ok(SocketFrame::Text(text.to_string())))),
  Poll::Ready(Some(Ok(Message::Binary(bytes)))) =>
    return Poll::Ready(Some(Ok(SocketFrame::Binary(bytes.to_vec())))),
  Poll::Ready(Some(Ok(Message::Ping(_)))) | Poll::Ready(Some(Ok(Message::Pong(_)))) => {
    let _ = Pin::new(&mut self.socket).poll_flush(cx);
  }
  // close/error classification follows
}
```

Retain text/binary conversion and keep Ping/Pong out of application streams. Improve the prototype by recording and classifying close code/reason: clean policy completes the stream; abnormal/protocol/policy/unsupported closure yields a typed error retaining both fields. On local drop/reset, send Close and continue driving read/flush until peer close or configurable timeout, then release transport.

**Validation pattern** (`src/transport/connection.rs` lines 292-330, 746-760): build and validate all public settings before channel allocation or I/O, convert errors at the boundary with `map_err`, and validate URLs through `IntoClientRequest`. Add non-zero message/frame/write bounds and close timeout to the same typed config-validation approach.

---

### `src/transport/connection.rs` (service/provider, event-driven/request-response)

**Analog:** `src/transport/connection.rs`, selectively retaining useful seams while removing the monolithic supervisor.

**Configuration shape** (lines 236-330): copy the documented public config structs, `Default`, `try_new`, and `validate` pattern. Change keep-alive default to 60 seconds and add consumer-configurable close timeout and stable interval. Backoff delay remains deterministic and capped:

```rust
fn delay(&self, failed_attempt: u32) -> Duration {
  let exponent = failed_attempt.saturating_sub(1) as i32;
  let seconds = self.initial_delay.as_secs_f64() * self.multiplier.powi(exponent);
  Duration::from_secs_f64(seconds.min(self.max_delay.as_secs_f64()))
}
```

**Passive state pattern:** use `Latest<ConnectionState>` as in current `Shared` lines 454-477, but remove `ConnectionEpoch`, epoch fields, `retrying`, and transport-specific demand counters from the public contract. Taps in `cold_websocket -> backoff_gate -> share` publish structural connection/backoff transitions into focused subjects.

**Anti-analog — do not copy** (lines 807-935): `DriverRunner::run` owns a persistent connect/reconnect loop, resets attempts immediately on handshake (lines 864-884), and `back_off` wakes into another connection attempt. Replace it with a passive construction gate that delays only an existing subscription and never initiates construction after demand disappears.

**Deterministic test doubles** (lines 1022-1127): copy the `FakeTransport`, `FakePeer`, `FakeConnector`, and `PendingConnector` pattern. Keep attempt counting in `AtomicUsize`, scripted transports in `Mutex<VecDeque<_>>`, and connector futures explicitly pending when testing cancellation.

**Paused-time lifecycle tests** (lines 1377-1498): retain `#[tokio::test(start_paused = true)]`, `tokio::time::advance`, and behavior-statement names. Rewrite expectations around session disposal/resubscription rather than epoch increments. Required matrix: simultaneous first subscriptions construct once; last drop starts delayed reset; demand before deadline reuses; zero duration tears down immediately; stale reset cannot clear a newer generation; cooldown wait is cancellable; cooldown expiry with zero demand constructs nothing; abnormal failures advance backoff; clean/local close do not; only stable-open interval resets accumulated backoff.

---

### `src/streams/mod.rs` (config/module facade, transform)

**Analog:** `src/streams/mod.rs` lines 52-70.

```rust
mod driver;
mod multicast;
mod operators;

pub use driver::{Driver, DriverError, DriverStopped, Shutdown};
pub use operators::{/* curated operator API */};
```

Register `mod share;` if split, and publicly re-export the chosen connector/reset policy and `tap`/`share` API. Promote only the subject types proven as public connector/observation contracts. Preserve the bottom-layer rule: this module must not depend on transport or relay.

---

### `src/transport/mod.rs` and `src/lib.rs` (config/module facades, transform)

**Analogs:** `src/transport/mod.rs` lines 1-5 and `src/lib.rs` lines 8-18.

```rust
pub mod connection;
pub mod websocket;

pub use connection::*;
// Prefer explicit curated exports from websocket where the private connector
// machinery must not leak.
```

Declare every new module before importing it. Keep canonical internal paths (`crate::streams`, `crate::transport`) and expose only the composable cold duplex primitive, typed frame/error/config types, and focused observation surface. Do not restore compatibility aliases or expose raw Tokio connector machinery merely to satisfy old prototype imports.

---

### Retained relay, demo, documentation, and planning artifacts

**Analogs:** `src/relay/protocol.rs`, `src/demos/relay_websocket.rs`, `README.md`, `.planning/ROADMAP.md`, `.planning/REQUIREMENTS.md`, and Phase 01 coverage artifacts.

Limit `src/relay/protocol.rs` to adapting typed data and terminal events across the new transport boundary; operation retry policy remains Phase 3. In the demo and README, preserve the existing explicit ownership pattern: construct inert values, spawn or await every returned driver/future, and demonstrate that passive state observation has no socket-demand edge. For ROADMAP.md and REQUIREMENTS.md, edit only Phase 02/CONN-04/CONN-05 wording while preserving IDs and traceability. Model `COVERAGE.md` after existing planning coverage artifacts: record the no-third-party-application-API determination and map every GOAL, REQ, RESEARCH, and CONTEXT item to a concrete plan or an explicit context-authorized exclusion.

## Shared Patterns

### Inert Construction and Explicit Ownership

**Sources:** `src/streams/operators.rs:191-229`, `src/streams/driver.rs:41-62`, `src/streams/mod.rs:35-43`

Factories/specifications perform no I/O. Polling/subscribing creates demand. Any background work has explicit owned driver/shutdown semantics; no operator spawns detached work.

### Bounded Delivery and Typed Loss

**Sources:** `src/streams/read.rs:15-24`, `src/streams/multicast.rs:31-93`

Use validated non-zero capacities. Slow transition subscribers receive `StreamError::Lagged { missed }`; latest-value connection state intentionally coalesces intermediate values.

### Typed Boundary Errors

**Sources:** `src/transport/connection.rs:37-102`, `src/streams/read.rs:74-98`

Define domain-specific `Error` enums, implement `Display` and `std::error::Error`, preserve close code/reason, use `map_err` at abstraction boundaries, and emit recoverable transport failures through streams rather than logging or panicking.

### Cancellation Is Drop Plus State Re-check

**Sources:** `src/streams/operators.rs:134-189`, `src/streams/driver.rs:97-109`, `src/transport/connection.rs:837-859`

Dropping a stream/future cancels owned work. `Notify` is only a wakeup, so re-check authoritative synchronized state around wait construction. Timer callbacks must validate generation/reset tokens.

### Passive Observability

**Source:** `src/streams/multicast.rs:95-147`

Feed `Latest`/`Multicast` from in-tree taps. Observing connection/backoff/diagnostic subjects never opens a shared-socket subscription and therefore never changes demand.

### Test Placement and Time Control

**Sources:** `src/streams/operators.rs:286-488`, `src/transport/connection.rs:1022-1560`

Keep tests colocated, test imports inside `#[cfg(test)]`, use fake connectors/transports, and use Tokio paused time for keep-alive/backoff/close deadlines. Avoid real sleeps and live relay dependencies.

## No Analog Found

No planned role lacks an analog. The exact new `share` reset-policy state machine and stable-interval backoff semantics have no complete existing implementation, but their constituent patterns are covered by `operators.rs`, `multicast.rs`, `driver.rs`, and `connection.rs`. The planner should use `02-RESEARCH.md` for the missing state-machine semantics and this map for repository style and seams.

## Metadata

**Analog search scope:** `src/streams/`, `src/transport/`, crate facade, colocated tests
**Primary analog files:** 7
**Pattern extraction date:** 2026-09-02
**Worktree note:** Existing modifications to `.planning/config.json` and `src/streams/operators.rs`, plus untracked `.gsd/` and research cache files, were preserved.
