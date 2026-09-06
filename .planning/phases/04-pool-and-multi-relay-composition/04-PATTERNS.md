# Phase 4: Pool and Multi-Relay Composition - Pattern Map

**Mapped:** 2026-09-06
**Files analyzed:** 9
**Analogs found:** 8 / 9

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|---|---|---|---|---|
| `Cargo.toml` | config | transform | `Cargo.toml` | exact |
| `src/lib.rs` | config / facade | transform | `src/lib.rs` | exact |
| `src/streams/mod.rs` | config / module boundary | transform | `src/streams/mod.rs` | exact |
| `src/streams/operators.rs` | utility | streaming / transform | `src/streams/operators.rs` | exact |
| `src/streams/share.rs` | utility | streaming / pub-sub | `src/streams/share.rs` | exact |
| `src/relay/identity.rs` | model / utility | transform | — | no close analog |
| `src/relay/pool.rs` | service | request-response / event-driven | `src/transport/connection.rs` | role-match |
| `src/relay/group.rs` | service | streaming / event-driven | `src/relay/protocol.rs` | role-match |
| `src/relay/mod.rs` | config / module boundary | transform | `src/relay/mod.rs` | exact |

Tests belong in each implementation module under `#[cfg(test)]`, matching `src/streams/operation.rs:193-282` and the existing relay/transport modules. Do not create a separate integration-test tree for this phase unless a public cross-module scenario cannot be expressed with controlled fakes.

## Pattern Assignments

### `src/relay/identity.rs` (model / utility, transform)

**Analog:** No close identity-value analog exists. Copy the public typed configuration/error conventions from `src/transport/connection.rs:381-458`; use the URL parsing and canonicalization contract in `04-RESEARCH.md` rather than inventing a string parser.

**Validation-before-allocation pattern** (`src/transport/connection.rs:414-457`):

```rust
/// Constructs and validates all public connection settings.
pub fn try_new(...) -> Result<Self, ConnectionConfigError> {
  let config = Self { ... };
  config.validate()?;
  Ok(config)
}

/// Validates configuration before allocating channels or starting I/O.
pub fn validate(&self) -> Result<(), ConnectionConfigError> {
  if self.command_capacity == 0 {
    return Err(ConnectionConfigError::ZeroCommandCapacity);
  }
  ...
}
```

Implement `RelayIdentity::try_new`/`TryFrom` as an entirely inert boundary: parse with `url::Url`, reject non-`ws`/`wss`, credentials, fragments, and missing host with a typed error, then retain the selectively canonicalized string. Derive or manually implement equality/hash solely over that canonical representation. Give all public types and error variants Rust doc comments; implement `Display` and `Error` for the public setup error as `src/streams/driver.rs:14-39` does.

### `src/relay/pool.rs` (service, request-response / event-driven)

**Analog:** `src/transport/connection.rs` — same cloneable handle plus explicit owner-driver construction, bounded configuration, permanent shutdown, and no I/O at construction.

**Imports/construction pattern** (`src/transport/connection.rs:878-972`):

```rust
pub fn managed_socket(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  managed_socket_with_connector(url, config, Arc::new(TokioWebSocketConnector))
}

pub fn managed_socket_with_connector(...) -> Result<(ManagedSocket, SocketDriver), ...> {
  config.validate().map_err(ManagedSocketSetupError::InvalidConfig)?;
  ...
  let socket = ManagedSocket { shared: shared.clone() };
  let driver = SocketDriver { future: Box::pin(runner.run()) };
  Ok((socket, driver))
}
```

Use the same return shape for a generic homogeneous factory: a synchronous/inert `Result<(Relay, ChildDriver), SetupError>`. Pool construction must validate immutable defaults before registering any entry. Keep one mutex-protected map keyed by `RelayIdentity`; linearize absent-to-entry insertion under that lock, but never await while it is held. The WebSocket factory adapts this existing `managed_socket` pair into `Relay::new(Nip01Codec::new(socket))`.

**Explicit-driver pattern** (`src/transport/connection.rs:864-875`):

```rust
#[must_use = "the connection does nothing until SocketDriver is spawned or awaited"]
pub struct SocketDriver {
  future: Pin<Box<dyn Future<Output = Result<(), ConnectionDriverError>> + Send>>,
}

impl Future for SocketDriver {
  type Output = Result<(), ConnectionDriverError>;
  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}
```

The aggregate pool driver owns every registered child driver and resolves only after shutdown cleanup has completed for every child. Reuse the generic boxed `Driver` shape if practical (`src/streams/driver.rs:10-12`), but keep the homogeneous factory boundary typed.

**Shutdown/stale admission pattern** (`src/transport/connection.rs:683-706`):

```rust
let snapshot = self.shared.session.lock().unwrap().clone();
if !snapshot.state.is_open() {
  return Err(LeaseSendError::NotOpen);
}
...
pub fn shutdown(&self) {
  self.shared.shutdown.store(true, Ordering::Release);
  self.shared.changed.notify_waiters();
}
```

Put identity/generation validity checks at every pooled-handle operation boundary. Removal first makes the entry stale/remove-invisible under the state lock, then synchronously signals its shutdown outside the lock. Whole-pool shutdown follows `Shutdown::shutdown` (`src/streams/driver.rs:85-109`): immediate, idempotent, out-of-band, and followed by awaiting the driver for cleanup confirmation.

### `src/streams/operators.rs` (utility, streaming / transform)

**Analog:** `src/streams/operators.rs` — free functions consume values by value, factory-mode operators return `OperationSpec`, and `async_stream::stream!` owns/drops the entire child tree.

**Factory composition pattern** (`src/streams/operators.rs:26-64`):

```rust
pub fn factory_timeout<T, E, L>(
  factory: OperationSpec<T, E, L>,
  duration: Duration,
  timeout_error: E,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: Clone + Send + 'static,
  L: Send + 'static,
{
  OperationSpec::new(move || {
    let mut child = Box::pin(factory.activate());
    let values = stream! {
      let deadline = tokio::time::sleep(duration);
      tokio::pin!(deadline);
      loop {
        tokio::select! {
          _ = &mut deadline => { drop(child); yield Err(error); return; }
          item = child.next() => match item { Some(item) => yield item, None => return }
        }
      }
    };
    Ok(((), Box::pin(values)))
  })
}
```

Implement generic `complete_when` with this activation-scoped shape: create exactly one shared child execution within the outer `OperationSpec`, feed its values to both observer/condition and downstream, and drop the owner when the condition fires. Keep whole-operation timeout as the separate existing `OperationSpec::timeout` layer (`src/streams/operation.rs:67-78`), so it emits one group-level error rather than synthetic per-child cancellation values.

**Lifecycle tap pattern** (`src/streams/operators.rs:142-171`):

```rust
OperationSpec::new(move || {
  let tapped = tap(factory.activate(), move |item| next(item),
                   move || complete(), move || cancel());
  Ok(((), Box::pin(tapped)))
})
```

Place generic readiness-order merge and selective LRU dedup here as reusable public operators. Their LRU state must be initialized inside the activation closure, never stored on the spec, and filtering must inspect only recognized event payloads after child items have already been relay-tagged. Unknown/status/error items pass through unchanged.

### `src/streams/share.rs` (utility, streaming / pub-sub)

**Analog:** `src/streams/share.rs` plus replay mechanics in `src/streams/multicast.rs` — ref-counted, first-poll sharing with reset/cancellation and bounded replay.

**Inert first-poll view pattern** (`src/streams/share.rs:153-210`, `305-347`):

```rust
pub fn events(&self) -> SharedView<T, E> {
  SharedView { inner: Arc::clone(&self.inner), state: ViewState::Cold, lease_generation: None }
}

fn poll_next(...) -> Poll<Option<Self::Item>> {
  if matches!(this.state, ViewState::Cold) { this.attach(); }
  ...
  match Pin::new(receiver).poll_next(cx) {
    Poll::Ready(Some(Ok(Fanout::Item(value)))) => Poll::Ready(Some(Ok(value))),
    Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(missed)))) =>
      Poll::Ready(Some(Err(ShareError::Lagged { missed }))),
    ...
  }
}
```

Extend `Shared` or add its sibling for the dynamic membership source: it must be cold, ref-counted, and give a new group activation the latest normalized set immediately. Do not use standalone `share_replay`; it has a separately application-run driver (`src/streams/operators.rs:481-521`) and violates the automatic zero-demand reset requirement.

**Drop/reset ownership pattern** (`src/streams/share.rs:350-447`):

```rust
impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for SharedView<T, E> {
  fn drop(&mut self) {
    if let Some(generation) = self.lease_generation.take() {
      Inner::release(&self.inner, generation);
    }
  }
}
...
if let Some(mut generation) = removed {
  if let Some(task) = generation.source_task.take() { task.abort(); }
  if let Some(task) = generation.reset_task.take() { task.abort(); }
}
```

Match this structural cancellation behavior. Bounded replay itself uses `Capacity` validation and atomically establishes retained/live delivery (`src/streams/multicast.rs:173-219`); retain observable lag rather than dropping it.

### `src/relay/group.rs` (service, streaming / event-driven)

**Analog:** `src/relay/protocol.rs` — operations are `OperationSpec`s, acquire state only on first poll, yield typed values/errors, and retain cleanup ownership in the stream lease.

**Cold typed-child factory pattern** (`src/relay/protocol.rs:887-970`):

```rust
pub fn subscribe(&self, filters: Vec<Filter>)
  -> OperationSpec<SubscriptionEvent, RelayOperationError<S::ParentEvent>, CloseReqOnDrop<S>>
{
  let socket = self.socket.clone();
  OperationSpec::new(move || {
    validate_req_filters(&filters).map_err(RelayOperationError::InvalidInput)?;
    ...
    let close = CloseReqOnDrop::new(socket.clone(), id.clone());
    let values = stream! {
      operation_socket.send_req(...).await.map_err(...)?;
      while let Some(incoming) = events.next().await {
        match incoming { ... }
      }
    };
    Ok((close, Box::pin(values)))
  })
}
```

Group methods must only construct inert specs. On first poll, normalize fixed members or poll the shared dynamic membership dependency, create one single-relay child per unique `RelayIdentity`, tag every `Result` with that identity, then merge in readiness/arrival order. A group operation owns its membership view, active-child map, selection/completion state, and all child streams so outer drop drops all of them atomically.

**Typed outcome preservation pattern** (`src/relay/protocol.rs:378-477`):

```rust
pub enum RequestEvent { Event(Event), Eose, Closed { message: String } }
pub enum RelayOperationError<P> {
  InvalidInput(Nip01EncodeError), Admission(SendError), CapabilityMissing(RelayCapability),
  Lagged { missed: u64 }, Transport(P), Timeout { duration: Duration }, ReplyViewExhausted,
}
```

Define a relay-tagged group item/error wrapper around these values; do not flatten protocol statuses or failures into logs or an aggregate publish summary. The generic dedup operator may suppress only `Event` variants, preserving first-seen identity. Dynamic membership completion freezes the final set and leaves existing child streams running; membership failure emits exactly one typed membership error and drops all children.

**Per-operation timeout override pattern** (`src/relay/protocol.rs:978-996`, `1184-1194`):

```rust
pub fn request_with_timeout(...) -> OperationSpec<..., (),> {
  assert!(!timeout.is_zero(), "request timeout must be non-zero");
  self.request_attempt(filters).timeout(timeout, RelayOperationError::Timeout { duration: timeout })
}
```

Give group request/publish builders the same default-plus-override shape, but route the whole-operation timeout through the generic wrapper after `complete_when` as required by the phase contract.

### `src/relay/mod.rs` (config / module boundary, transform)

**Analog:** `src/relay/mod.rs:58-66`.

```rust
pub mod protocol;

pub use protocol::{
  ClientMessage, CloseReqOnDrop, Nip01Codec, ..., Relay, RelayCapabilities,
  ..., SubscriptionEvent, TypedRelaySocket,
};
```

Declare `identity`, `pool`, and `group` next to `protocol`, then curate only the Phase 4 public types/functions through explicit `pub use` lists. Preserve the existing module documentation/examples and add public docs for all exposed Phase 4 API.

### `src/streams/mod.rs` and `src/lib.rs` (module/facade configuration, transform)

**Analog:** `src/streams/mod.rs:52-74` and `src/lib.rs:9-19`.

```rust
mod operators;
...
pub use operators::{
  SharedOperationSpec, combine_latest, distinct_until_changed, factory_repeat, ...,
};
```

```rust
pub mod relay;
pub mod streams;
pub mod transport;
pub use streams::{Driver, Source, StreamError};
```

Keep stream helpers exported from `streams`, while relay identity/pool/group types remain under `relay` unless there is a deliberate primary-facade reason. Use canonical internal paths (`crate::streams`, `crate::relay::protocol`, `crate::transport`) rather than legacy compatibility aliases.

### `Cargo.toml` (config, transform)

**Analog:** existing direct dependency declarations at `Cargo.toml:9-18`.

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
futures-util = { version = "0.3", default-features = false, features = ["std", "sink"] }
async-stream = "0.3"
```

Add direct `url` and `lru` dependencies specified by the research, rather than relying on transitive dependencies. Use `url` for structural parsing/canonical component access and `lru::LruCache` with `NonZeroUsize` for the bounded activation-local event-ID cache.

## Shared Patterns

### Explicit execution and shutdown

**Source:** `src/streams/driver.rs:41-109`

```rust
/// `shutdown` is synchronous and idempotent.
pub fn shutdown(&self) {
  if !self.shared.stopped.swap(true, Ordering::AcqRel) {
    self.shared.changed.notify_waiters();
  }
}
```

**Apply to:** pool aggregate driver, pool removal, whole-pool shutdown. Signal synchronously; await the separately owned driver before claiming cleanup is complete.

### Cold operation acquisition and structural cancellation

**Source:** `src/streams/operation.rs:45-65, 146-184`

```rust
pub fn activate(&self) -> Operation<T, E, L> {
  Operation { state: OperationState::Unactivated(Some(Arc::clone(&self.activator))) }
}
...
Ok((lease, stream)) => OperationState::Active { _lease: lease, stream },
```

**Apply to:** all fixed/dynamic group subscription, request, publish, completion, merge, and dedup factories. Resource-owning leases and child streams must live inside the activated operation, never in the spec or a hidden task.

### Typed stream failures and bounded loss

**Source:** `src/streams/share.rs:332-345`; `src/relay/protocol.rs:938-967`

```rust
Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(missed)))) =>
  Poll::Ready(Some(Err(ShareError::Lagged { missed })))
...
yield Err(RelayOperationError::Lagged { missed });
return;
```

**Apply to:** membership sharing, pool delivery, and group results. Preserve lag, transport termination, cancellation, timeout, EOSE/CLOSED, and publish acknowledgements as typed observable outcomes; do not log-and-drop them.

### Public validation and errors

**Source:** `src/transport/connection.rs:414-457`; `src/streams/driver.rs:18-39`

**Apply to:** relay identity, pool defaults, capacities, and duration builders. Validate before channels/drivers/I/O; report invalid user configuration with typed `Result` errors. Reserve assertions only for invariant-enforced internal defaults consistent with existing code.

## No Analog Found

| File | Role | Data Flow | Reason |
|---|---|---|---|
| `src/relay/identity.rs` | model / utility | transform | No existing public URL canonical-identity value; it is new Phase 4 domain behavior. Reuse validation/error conventions, but drive semantics from the locked canonicalization table. |

## Metadata

**Analog search scope:** `Cargo.toml`, `src/lib.rs`, `src/streams/{mod,operation,operators,share,multicast,driver}.rs`, `src/relay/{mod,protocol}.rs`, `src/transport/connection.rs`

**Files scanned:** 12

**Tracked-source gate:** Every named analog was verified with `git ls-files` and is tracked.

**Pattern extraction date:** 2026-09-06
