# Rustic Applesauce

Rustic Applesauce is an idiomatic Rust foundation for composing Nostr relay work as lazy asynchronous streams. Version 0.1 is deliberately client-only: it contains generic stream contracts, WebSocket transport, and typed NIP-01 client operations. Event stores, models, relay servers, alternate transports, and process or filesystem backends are deferred.

The public crate is imported as `rustic_applesauce`. Its most common stream contracts—`Source`, `Driver`, and `StreamError`—are available at the crate root; the complete foundation is under `rustic_applesauce::streams`.

## Quick start

```sh
cargo test --all-targets
cargo test --doc
cargo clippy --all-targets -- -D warnings
cargo doc --open
```

## Operations are lazy and single-use

Cloneable handles or `OperationSpec` values describe repeatable work without starting it. Calling `activate()` creates a new `Operation`, which intentionally does not implement `Clone`. Each activated operation is one stream cursor and one action.

Demand is acquired only on the operation's first poll—not when its specification is constructed, cloned, or activated. Successful activation owns one opaque lease until the inner stream completes or the operation is dropped. Dropping an operation is cancellation at this primitive boundary: it releases the lease exactly once and emits no cancellation item because the consumer no longer exists. Activation failure is emitted once as a typed terminal item. Completed operations are fused, so later polls remain `None` and never reacquire demand.

```rust
use futures_util::{stream, StreamExt};
use rustic_applesauce::streams::{BoxStream, OperationSpec};

# async fn example() {
let specification: OperationSpec<&'static str, &'static str, ()> = OperationSpec::new(|| {
  let values: BoxStream<Result<&'static str, &'static str>> =
    Box::pin(stream::iter([Ok("first"), Ok("second")]));
  Ok(((), values))
});

// Specifications are inert and cloneable. Each activation is a fresh action.
let repeated = specification.clone();
let mut operation = specification.activate();
assert_eq!(operation.next().await, Some(Ok("first")));
drop(operation); // releases this action's lease

let values: Vec<_> = repeated.activate().collect().await;
assert_eq!(values, [Ok("first"), Ok("second")]);
# }
```

## Bounded delivery is explicit

`Source` gives each consumer an independent bounded view. A slow consumer cannot hold up shared work indefinitely. The default delivery contract reports `StreamError::Lagged { missed }` and then continues from retained data. Code that cannot safely resume can wrap a view with `strict_on_lag`; that adapter emits the lag error once and then terminates permanently. Latest-value observation is a separate semantic and may coalesce intermediate states.

Public capacities are validated before channel construction. Zero capacity is returned as a typed `CapacityError`; it does not reach a channel constructor and does not panic. Producers likewise distinguish queue saturation from a stopped driver instead of erasing both into one failure.

```rust
use futures_util::{stream, StreamExt};
use rustic_applesauce::streams::{StreamError, strict_on_lag};

# async fn example() {
let delivery = stream::iter([
  Ok(1),
  Err(StreamError::Lagged { missed: 2 }),
  Ok(4),
]);
let observed: Vec<_> = strict_on_lag(delivery).collect().await;
assert_eq!(observed, [Ok(1), Err(StreamError::Lagged { missed: 2 })]);
# }
```

## Outcomes stay scoped and typed

There is no universal error enum. Delivery loss belongs to `StreamError`, while transport and protocol layers preserve their own concrete outcomes. Across the retained client stack, the six STRM-03 categories remain distinct:

| Scope | Typed outcome |
|---|---|
| Lifecycle | connection state and driver-stopped outcomes |
| Protocol | decoded NIP-01 messages and protocol errors |
| Timeout | operation-specific timeout outcomes |
| Cancellation | operation- or connection-scoped cancellation outcomes |
| Lag | `StreamError::Lagged { missed }` |
| Saturation | bounded-command saturation outcomes |

A child operation's terminal failure is terminal only at that operation's scope. A parent composition may preserve it as a nonterminal typed parent value while other children continue. No category is represented by silent `None`, and none is interchangeable with another category.

## Drivers and shutdown

Handles are inert. A separately owned `Driver` future performs background work, and the application chooses where it is polled. `shutdown()` is a synchronous, cloneable, idempotent signal outside bounded work queues. Once signalled it is permanent: new work is rejected, active and queued work is resolved with typed outcomes where a consumer remains, leases and owned resources are released, and connect, backoff, idle, and active wait states are awakened promptly. Await the driver to confirm cleanup.

```rust,no_run
use futures_util::StreamExt;
use rustic_applesauce::Filter;
use rustic_applesauce::relay::{Nip01Codec, Relay, RequestEvent};
use rustic_applesauce::transport::{ConnectionConfig, managed_socket};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (socket, driver) = managed_socket(
  "wss://relay.example.com",
  ConnectionConfig::default(),
)?;
let driver = tokio::spawn(driver);
let relay = Relay::new(Nip01Codec::new(socket));

// Construction is inert. Polling the request creates transport demand and
// yields protocol values alongside typed parent lifecycle and delivery events.
let mut request = relay.request(vec![Filter {
  kinds: Some(vec![1]),
  limit: Some(1),
  ..Filter::default()
}]).activate();
while let Some(event) = request.next().await {
  if matches!(event, Ok(RequestEvent::Eose)) {
    break;
  }
}

relay.shutdown();
driver.await??; // confirms that driver-owned cleanup completed
# Ok(())
# }
```

## Typed single-relay operations

Subscription, finite request, and publish methods return inert factories. Demand,
the correlation view, identifier, and deadline begin only when an activated
operation is first polled. Every activation is atomic to the transport session
that admitted its `REQ` or `EVENT`; reconnecting does not silently reconstruct it.

A live subscription emits `SubscriptionEvent::Eose` and keeps listening. A finite
request attempts its best-effort `CLOSE` and releases activation-local demand
before emitting `RequestEvent::Eose`, then completes. It is therefore safe to
break on EOSE while retaining the stream binding. Relay `CLOSED` is a final normal
value carrying the relay's untrusted reason string. Dropping either operation
cancels its local demand and makes one best-effort `CLOSE` only after admission.
Empty filter lists fail as typed invalid input before a reply view, request ID, or
transport demand is allocated. Timeouts cover the whole activation and are not
reset by incoming events.

```rust,no_run
use futures_util::StreamExt;
use rustic_applesauce::Filter;
use rustic_applesauce::relay::{
  Nip01Codec, Relay, RelayDiagnostic, RequestEvent, SubscriptionEvent,
};
use rustic_applesauce::streams::Source;
use rustic_applesauce::transport::{ConnectionConfig, managed_socket};
use std::time::Duration;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (socket, driver) = managed_socket(
  "wss://relay.example.com",
  ConnectionConfig::default(),
)?;
let driver = tokio::spawn(driver);
let relay = Relay::new(Nip01Codec::new(socket));

let live = relay.subscribe(vec![Filter::default()]);
let finite = relay.request_with_timeout(
  vec![Filter::default()],
  Duration::from_secs(5),
);
let mut diagnostics = relay.diagnostics().events();
let mut subscription = live.activate();
let mut request = finite.activate();

if let Some(Ok(SubscriptionEvent::Eose)) = subscription.next().await {
  // The live subscription remains open after its stored-event prefix.
}
while let Some(value) = request.next().await {
  if matches!(value, Ok(RequestEvent::Eose | RequestEvent::Closed { .. })) {
    break;
  }
}
if let Some(RelayDiagnostic::Notice { message }) = diagnostics.next().await {
  // Escape relay-controlled text before presenting it in a UI or log.
  let _untrusted = message;
}
drop(subscription); // cancellation releases demand and attempts CLOSE once
relay.shutdown();
driver.await??;
# Ok(())
# }
```

Operation failures keep admission, missing capabilities, bounded-view lag,
transport termination, cancellation, unexpected reply-view exhaustion, and
timeout distinct. An exhausted reply view after REQ admission is a terminal
`RelayOperationError`; after EVENT admission it is
`PublishError::Indeterminate`, because remote persistence is unknown. Relay-wide
`NOTICE` and decode diagnostics are observed through `Relay::diagnostics`, not
duplicated into correlated operations. A finite request can explicitly use the generic
`OperationSpec::retry`; values emitted by failed attempts remain visible, so
callers must tolerate duplicates.

Publishing a prebuilt, already-signed event emits one `PublishAck` and then
completes. The default acknowledgement deadline is 15 seconds and
`publish_with_timeout` overrides it. The convenience `publish` factory performs
exactly one send attempt. A disconnect after admission is
`PublishError::Indeterminate`: the relay may already have stored the event.

```rust,no_run
use futures_util::StreamExt;
use rustic_applesauce::Event;
use rustic_applesauce::relay::{Nip01Codec, PublishError, Relay};
use rustic_applesauce::transport::{ConnectionConfig, managed_socket};
use std::time::Duration;

# async fn example(event: Event) -> Result<(), Box<dyn std::error::Error>> {
let (socket, driver) = managed_socket(
  "wss://relay.example.com",
  ConnectionConfig::default(),
)?;
let driver = tokio::spawn(driver);
let relay = Relay::new(Nip01Codec::new(socket));

// Safe default: one attempt, with an explicit per-operation deadline.
let acknowledgement = relay
  .publish_with_timeout(event.clone(), Duration::from_secs(10))
  .activate()
  .next()
  .await;

// Advanced opt-in: this may publish twice. Replaying after an indeterminate
// post-admission loss can duplicate an event the relay already stored.
let mut risky_retry = relay
  .publish_attempt(event)
  .retry(1, |error| matches!(error, PublishError::Indeterminate { .. }))
  .activate();
let _ = risky_retry.next().await;

let _ = acknowledgement;
relay.shutdown();
driver.await??;
# Ok(())
# }
```

## Phase 1 source and probe audit

The following ledger records each required probe as a separate disposition. The named tests live beside their implementations, use typed boundary errors, and run as part of the full quality suite.

The audit gate is executable as one command:

```sh
cargo fmt --all -- --check && \
  cargo test --all-targets && \
  cargo test --doc && \
  cargo clippy --all-targets -- -D warnings
```

| # | Probe | Explicit disposition |
|---:|---|---|
| 1 | STRM-01 concurrency | Plan 01 flagged the assumption and added an independent cloned-spec activation test. |
| 2 | STRM-02 unclassified cancellation | Plan 01 flagged the assumption; drop releases the lease without an item, per D-14. |
| 3 | STRM-03 scoped outcomes | Active `relay::protocol` tests cover concrete composition, malformed frames, correlation, cancellation, and typed parent loss. |
| 4 | STRM-04 concurrency | Plan 02 flagged the assumption and added a slow/fast consumer test. |
| 5 | REL-02 adjacency | Plan 02 flagged the assumption; zero is rejected and one is accepted. |
| 6 | REL-02 empty input | Plan 02 flagged the assumption; an open empty source remains pending. |
| 7 | REL-02 equal order | Plan 02 flagged the assumption; duplicates preserve send order. |
| 8 | STRM-05 unclassified states | Plan 03 flagged the assumption and added a four-state shutdown harness. |
| 9 | Compiled client inventory | Cargo metadata registers one library and exactly one retained binary; all-target checks therefore compile the WebSocket demo while deferred targets remain absent. |

## Current crate surface

- `rustic_applesauce::streams`: lazy operation specifications and operations, bounded read-side contracts, typed delivery/configuration errors, and explicit driver/shutdown ownership.
- `rustic_applesauce::transport`: protocol-neutral managed WebSocket client lifecycle and connection primitives.
- `rustic_applesauce::relay`: typed NIP-01 client messages and operations.
- `rustic_applesauce::event`: Nostr event and filter value types.

The first release does not promise public multicast implementations, generic sending/duplex traits, RxJS-style operators, event storage, reactive models, relay serving, Unix sockets, JSONL storage, or command-backed transports.
