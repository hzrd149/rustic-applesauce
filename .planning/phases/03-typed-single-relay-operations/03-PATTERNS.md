# Phase 3: Typed Single-Relay Operations - Pattern Map

**Mapped:** 2026-09-04
**Files analyzed:** 7 modified files
**Analogs found:** 7 / 7

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|---|---|---|---|---|
| `src/streams/operation.rs` | utility / factory | request-response, lifecycle | `src/streams/operation.rs` | exact, evolve in place |
| `src/streams/operators.rs` | utility / operator | transform, retry, timeout | `src/streams/operators.rs` | exact, evolve in place |
| `src/streams/read.rs` | utility / source contract | pub-sub, bounded streaming | `src/streams/read.rs` | exact, documentation/API alignment |
| `src/relay/protocol.rs` | service / protocol adapter | request-response, streaming | `src/relay/protocol.rs` | exact, refactor retained implementation |
| `src/relay/mod.rs` | config / module facade | API export | `src/streams/mod.rs` | role-match |
| `src/streams/mod.rs` | config / module facade | API export | `src/streams/mod.rs` | exact, evolve in place |
| `src/lib.rs` | config / crate facade | API export | `src/lib.rs` | exact, evolve in place |

No separate test file is implied: repository convention and research both place Phase 3 unit tests inside `operation.rs`, `operators.rs`, and especially `protocol.rs` under `#[cfg(test)]`.

## Pattern Assignments

### `src/streams/operation.rs` (utility/factory, lifecycle)

**Analog:** `src/streams/operation.rs`

Preserve the established cloneable inert factory and non-cloneable execution split. Extend this vocabulary rather than introducing a relay-specific observable trait.

**Imports and erased activator pattern** (lines 3-11):

```rust
use crate::streams::BoxStream;
use futures_util::Stream;
use futures_util::stream::FusedStream;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

type Activator<T, E, L> =
  dyn Fn() -> Result<(L, BoxStream<Result<T, E>>), E> + Send + Sync + 'static;
```

**Cloneable specification and first-poll activation** (lines 30-63):

```rust
pub struct OperationSpec<T, E, L> {
  activator: Arc<Activator<T, E, L>>,
}

impl<T, E, L> Clone for OperationSpec<T, E, L> {
  fn clone(&self) -> Self {
    Self { activator: Arc::clone(&self.activator) }
  }
}

impl<T, E, L> OperationSpec<T, E, L> {
  pub fn new<A>(activator: A) -> Self
  where
    A: Fn() -> Result<(L, BoxStream<Result<T, E>>), E> + Send + Sync + 'static,
  {
    Self { activator: Arc::new(activator) }
  }

  pub fn activate(&self) -> Operation<T, E, L> {
    Operation {
      state: OperationState::Unactivated(Some(Arc::clone(&self.activator))),
    }
  }
}
```

**Execution/fusion pattern** (lines 73-128): retain a state enum with `Unactivated`, `Active { _lease, stream }`, one-shot activation error, and permanent `Terminated`. The opaque lease lives exactly as long as the execution. Protocol IDs, source views, deadlines, and cleanup guards must be created by the activator, never by factory construction.

**Testing pattern** (lines 159-217): copy the behavioral tests proving construction/cloning/unpolled drop are inert, cloned specifications activate independently, completion releases once and fuses, and activation failure is emitted exactly once.

---

### `src/streams/operators.rs` (utility/operator, transform and retry)

**Analog:** `src/streams/operators.rs`

Factory-aware timeout/repeat/tap APIs should follow the existing free-function, generic-stream style, then be re-exported from `streams/mod.rs`. If an extension trait is added, its methods should be thin wrappers around these primitives.

**Imports and async generator pattern** (lines 1-9):

```rust
use super::{BoxStream, Driver, Multicast, Replay, StreamError};
use async_stream::stream;
use futures_util::stream::iter;
use futures_util::{Stream, StreamExt, pin_mut};
use std::pin::Pin;
use std::task::{Context, Poll};
```

**Retry reconstruction pattern** (lines 258-296):

```rust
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
      let mut failure = None;
      while let Some(item) = source.next().await {
        match item {
          Ok(value) => yield Ok(value),
          Err(error) => { failure = Some(error); break; }
        }
      }
      match failure {
        None => return,
        Some(error) if remaining == 0 => { yield Err(error); return; }
        Some(_) => remaining -= 1,
      }
    }
  }
}
```

This already matches D-04: successful values remain emitted, intermediate errors are suppressed, and each retry calls the factory again. Adapt it to `OperationSpec` without resetting an existing stream. A timeout operator must construct its deadline per activation and cover the complete stream until terminal completion; emitted `EVENT` values must not reset it.

**Cancellation observation pattern** (lines 31-84): `Tap` calls `on_complete` exactly once on `None` and `on_cancel` from `Drop` only when not terminated. Reuse this drop-based distinction for any factory tap wrapper.

**Testing pattern** (lines 475-490): count factory calls with `Arc<AtomicUsize>` and assert both retained values and only the exhausted error. Add paused-time deadline tests here or in `protocol.rs`.

---

### `src/streams/read.rs` (utility/source contract, bounded pub-sub)

**Analog:** `src/streams/read.rs`

Update the Observable analogy in `BoxStream` documentation: a boxed stream is one execution/view; `OperationSpec` or another reusable source is the observable-like factory.

**Public source pattern** (lines 61-72):

```rust
pub trait Source: Clone + Send + Sync + 'static {
  type Event: Clone + Send + 'static;
  fn events(&self) -> BoxStream<Self::Event>;
}
```

Use this contract for the public decoded-message and diagnostic sources: cloneable handles, fresh independent views, no work started by opening a view. Do not add a central correlation registry.

**Bounded-loss pattern** (lines 15-24, 74-82): source views report `StreamError::Lagged { missed }` in-band and implement typed `Display`/`Error`. Relay operation errors should preserve this variant rather than stringify it.

**Strict terminal adapter pattern** (lines 100-120): when lag makes an atomic operation unreliable, yield the typed lag error once and terminate permanently, matching `strict_on_lag`.

---

### `src/relay/protocol.rs` (service/protocol adapter, request-response and streaming)

**Analog:** `src/relay/protocol.rs` for codec/routing/cleanup; `src/streams/operation.rs` for the new return type; `src/transport/connection.rs` for concrete terminal causes.

This is the primary refactor target. Retain wire types and codec behavior while separating decoded messages, relay diagnostics, operation values, and terminal errors.

**Imports pattern** (lines 3-13):

```rust
use crate::event::{Event, Filter};
use crate::streams::{BoxStream, Duplex, Multiplex, MultiplexParent, SendError};
use crate::transport::connection::{
  ConnectionEvent, ManagedSocket, ManagedSocketEvent, SocketFrame,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
```

Add canonical `crate::streams::OperationSpec`/operator imports here; keep test-only channel and synchronization imports inside the test module.

**Typed codec and validation pattern** (lines 68-154, 156-292): retain `ClientMessage`/`RelayMessage` enums, compact JSON arrays, structural arity/type checks, 1–64 character subscription-ID validation, serde conversion, and `Nip01DecodeError { raw, error }`. Malformed frames remain diagnostics, not fatal stream errors.

**Parent preservation and decoded source pattern** (lines 294-318, 380-405):

```rust
pub enum RelayEvent<P> {
  Message(RelayMessage),
  Parent(P),
  DecodeError(Nip01DecodeError),
}

Nip01Codec::new(Multiplex::new(self.inner.clone(), |event| {
  match S::split_event(event) {
    Ok(SocketFrame::Text(raw)) => match decode_relay_message(&raw) {
      Ok(message) => RelayEvent::Message(message),
      Err(error) => RelayEvent::DecodeError(error),
    },
    Err(parent) => RelayEvent::Parent(parent),
    // binary decode failures are also RelayEvent::DecodeError
  }
}))
```

Expose a typed-message source and a separate relay diagnostic source. Diagnostics include `NOTICE` and decode failures once at relay scope. Terminal parent values must be mapped into concrete typed operation errors for every affected operation.

**Subscribe-before-send and local correlation pattern** (lines 577-623): open `socket.relay_events()` before awaiting `send_req`; compare exact local IDs; ignore `RelayMessage::_` values that do not match. Move ID allocation from lines 556-559 inside the `OperationSpec` activator so every activation gets fresh state.

**Publish correlation pattern** (lines 627-668): open the routing view before `send_event`, correlate `OK` by `event_id`, retain `accepted` and `message`, then end with `None`. Replace stringified post-admission disconnect with a concrete indeterminate terminal error. The convenience publish factory must activate only once; generic user-composed retry remains possible.

**Exactly-once cleanup pattern** (lines 676-698):

```rust
struct CloseReqOnDrop<S: TypedRelaySocket> {
  socket: S,
  id: String,
  armed: bool,
}

impl<S: TypedRelaySocket> CloseReqOnDrop<S> {
  fn attempt(&mut self) {
    if !self.armed { return; }
    self.armed = false;
    let _ = self.socket.close_req(self.id.clone());
  }
}

impl<S: TypedRelaySocket> Drop for CloseReqOnDrop<S> {
  fn drop(&mut self) { self.attempt(); }
}
```

Arm only after successful REQ admission. Finite EOSE explicitly attempts CLOSE before normal completion; relay `CLOSED` disarms and emits a typed reason value before normal completion; terminal transport loss disarms because the session is gone. Normal completion is `None`, not a synthetic `Completed` value.

**Typed lower-layer error pattern:** `src/transport/connection.rs` lines 177-199 exposes `Disconnected { cause: Arc<ConnectionError>, will_retry }`, `Cancelled`, and `Delivery(StreamError)`. Preserve these categories in operation errors; do not retain `ReqEvent::Error(String)` or `PublishEvent::Error(String)`.

**Test harness pattern** (`protocol.rs` lines 700-805): extend `FiniteSocket`, which owns queued bounded event receivers plus send/CLOSE counters and controllable admission failure. Keep tests colocated. Critical additions are two inert activations with distinct IDs/views, concurrent routing, relay-wide single diagnostic delivery, whole-request timeout under paused time, publish timeout and indeterminate failure, exact CLOSE counts, and convenience-publish versus explicitly retried publish.

---

### `src/relay/mod.rs` (module facade, API export)

**Analog:** `src/streams/mod.rs` lines 52-73.

Keep implementation modules private where possible and explicitly curate public protocol, source, diagnostic, factory, value, error, and configuration types. Avoid an indiscriminate wildcard if internal helpers are introduced. The existing minimal facade is:

```rust
pub mod protocol;
pub use protocol::*;
```

Use the streams facade's explicit-export style for the stable Phase 3 surface.

---

### `src/streams/mod.rs` (module facade, API export)

**Analog:** `src/streams/mod.rs`

Follow the existing private-module plus explicit-re-export pattern (lines 52-73):

```rust
mod operation;
mod operators;
mod read;

pub use operation::{Operation, OperationSpec};
pub use operators::{ /* selected public factory operators */ };
pub use read::{AdmissionError, BoxStream, Capacity, CapacityError, Source, StreamError};
```

Update module docs so `OperationSpec` is the reusable factory and `BoxStream`/`Operation` are single-consumer executions. Export any extension trait here, not through a relay-specific compatibility alias.

---

### `src/lib.rs` (crate facade, API export)

**Analog:** `src/lib.rs` lines 8-18.

Preserve the layered module declaration order and expose only primary convenience types at the crate root:

```rust
pub mod event;
pub mod relay;
pub mod streams;
pub mod transport;

pub use event::{Event, Filter, ReplaceKey, candidate_wins, compare_events_newest_first};
pub use streams::{Driver, Source, StreamError};
```

Phase 3 public types must at minimum remain reachable through `rustic_applesauce::relay` and factory/operator primitives through `rustic_applesauce::streams`. Add crate-root re-exports only for the intentionally primary consumer surface; do not recreate legacy `layered`/`nip01` aliases.

## Shared Patterns

### Laziness and lifecycle

**Source:** `src/streams/operation.rs:13-17,42-63,83-128`  
**Apply to:** all subscription, request, and publish factories.

- Construction and cloning are inert.
- First poll performs activation.
- Each activation owns fresh ID/view/timer/lease/cleanup.
- Drop disposes the complete attempt tree; completion is fused.

### Typed error boundaries

**Sources:** `src/streams/read.rs:15-24,74-98`; `src/transport/connection.rs:177-229`; `src/relay/protocol.rs:196-229`  
**Apply to:** decoded sources and all operation executions.

Use typed variants for lag, admission/send failure, timeout, cancellation, transport termination, decode diagnostics, and indeterminate publish-after-admission. Implement `fmt::Display` and `std::error::Error`; use `Arc` for cloneable lower-layer causes already shared by the transport.

### Routing order

**Source:** `src/relay/protocol.rs:577-621,636-665`  
**Apply to:** REQ and EVENT activations.

Open the source view before awaiting send admission, then correlate locally by exact subscription/event ID. Unmatched valid messages are ignored.

### Bounded observation

**Source:** `src/streams/read.rs:15-24,61-72,100-120`  
**Apply to:** decoded-message and diagnostic sources.

Keep fan-out bounded and loss observable. An atomic operation should terminate on lag rather than silently continue with an incomplete routing history.

### Tests

**Sources:** `src/streams/operation.rs:130-219`; `src/streams/operators.rs:353-601`; `src/relay/protocol.rs:700-1080`  
**Apply to:** all modified implementation files.

Tests remain colocated under `#[cfg(test)]`; async behavior uses `#[tokio::test]`; counters use `Arc<AtomicUsize>`; protocol fixtures use bounded `mpsc` and shared send/CLOSE logs. Name tests as complete behavior statements.

## No Analog Found

None. Every implied Phase 3 modification has a strong in-repository analog. The exact new public error/diagnostic enum names and timeout operator API remain planner discretion, but their implementation patterns are covered above.

## Metadata

**Analog search scope:** `src/streams/`, `src/relay/`, `src/transport/`, crate facade  
**Strong analogs inspected:** 5 (`operation.rs`, `operators.rs`, `read.rs`, `protocol.rs`, `connection.rs`)  
**Facade files inspected:** 3 (`relay/mod.rs`, `streams/mod.rs`, `lib.rs`)  
**Pattern extraction date:** 2026-09-04
