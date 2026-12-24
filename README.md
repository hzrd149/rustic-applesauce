# Rustic Applesauce

Rustic Applesauce is an idiomatic Rust library for composing Nostr relay work as lazy asynchronous streams on Tokio. Version 0.1 is client-only: it ships the streams core, a demand-driven WebSocket transport, typed single-relay NIP-01 operations, relay groups, and a relay pool. The package is `rustic-applesauce` and the import name is `rustic_applesauce`.

Everything in the crate follows four rules:

- Handles are inert — constructing anything starts no work; a separately owned `Driver` future does the work and the application spawns it.
- Work is lazy — an `OperationSpec` is a cloneable description; `.activate()` creates a single-use `Operation` whose demand begins on first poll, and dropping it is cancellation.
- Connections are demand-driven — relays connect because someone is polling an operation, and idle connections shut down after a keep-alive window.
- Delivery is bounded — slow consumers get a typed `StreamError::Lagged` report instead of silently stalling or buffering without limit.

All snippets below are illustrative pseudo-Rust — names are real, but details are simplified to show the streaming model; see the rustdoc for exact signatures.

## Feature tour

### Streams core

The foundation lives in `rustic_applesauce::streams`; every higher layer is written against it.

- `OperationSpec` describes repeatable work: clone it per consumer, `activate()` a fresh single-use `Operation` for each run, and demand begins only on the first poll.
- `Source` and `Sender` split a feed into independent read and write halves; `Duplex` is both halves plus shutdown.
- Hot sharing is built in: `share` gives every subscriber the values sent from now on, and `share_replay` adds a bounded replay of recent values.
- Operators compose specs — `switch_map`, `combine_latest`, `with_latest_from`, `dedup_lru_by`, `distinct_until_changed`, `retry`, `factory_timeout`, `tap`, `start_with`, and `Tagged`/`TaggedMerge` for merging streams without losing track of origin.
- Views are bounded by default; `strict_on_lag` turns a lag report into a terminal error for consumers that cannot tolerate loss.
- `Driver` and `Shutdown` make lifecycle explicit: spawn the driver, signal shutdown synchronously, await the driver to confirm cleanup.

Each layer keeps its own typed outcomes — connection lifecycle, protocol errors, timeouts, cancellation, and delivery loss (`StreamError::Lagged`) stay distinct instead of collapsing into one universal error enum.

```rust
// Illustrative pseudo-Rust — names are real, details simplified.
use futures_util::StreamExt;
use rustic_applesauce::streams::{OperationSpec, StreamError};

// A spec is an inert, cloneable description of repeatable work.
let spec: OperationSpec<Item, StreamError, ()> = numbers();
let rerun = spec.clone(); // same work, runnable again
let mut operation = spec.activate(); // demand starts on first poll
while let Some(value) = operation.next().await {
  match value {
    Ok(item) => handle(item),
    // A bounded view reports exactly what it missed, then keeps going.
    Err(StreamError::Lagged { missed }) => resync(missed),
    Err(error) => break, // other failures end only this operation
  }
}
let mut replay = rerun.activate(); // a fresh, independent run
```

### WebSocket transport

`rustic_applesauce::transport` owns the connection lifecycle so nothing above it deals with sockets directly.

- `managed_socket(url, ConnectionConfig)` returns an inert socket handle plus its `Driver`; spawn the driver and poll operations through the socket.
- Lost connections reconnect automatically with exponential backoff tuned by `BackoffConfig`.
- State is observable, not hidden: lifecycle transitions and failures arrive as `ManagedSocketEvent` values on a stream.
- Polling takes a `ConnectionLease` that ties the connection's lifetime to live operation demand — when nobody is polling, the connection idles closed after a keep-alive window.

```rust
// Illustrative pseudo-Rust — names are real, details simplified.
use futures_util::StreamExt;
use rustic_applesauce::transport::{managed_socket, ConnectionConfig, ManagedSocketEvent};

// Inert construction: the handle exists, the connection does not yet.
let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
let driver = tokio::spawn(driver);

// Subscribing holds a demand lease — this poll is why the socket connects.
let mut events = socket.subscribe();
while let Some(event) = events.next().await {
  match event {
    ManagedSocketEvent::Connection(change) => log(change), // states, failures
    ManagedSocketEvent::Delivery(loss) => resync(loss), // bounded, reported
  }
}
socket.shutdown(); // synchronous, permanent
driver.await??; // awaiting the driver confirms cleanup
```

### One relay: typed NIP-01 operations

`rustic_applesauce::relay` wraps a managed socket with `Nip01Codec` and `Relay` to turn frames into typed client operations.

- `subscribe` is live: it stays open after EOSE and keeps streaming new events.
- `request` and `request_with_timeout` are finite: they complete at EOSE with a best-effort CLOSE.
- `publish` and `publish_with_timeout` perform exactly one attempt and end with a typed `PublishAck`; `publish_attempt` exposes the atomic attempt for explicit retry, which can duplicate an event after an indeterminate loss.
- `diagnostics()` surfaces relay NOTICE messages and decode failures as their own stream, separate from operation results.
- `shutdown()` stops the relay; awaiting the driver confirms cleanup.

Relay-returned strings — NOTICE text and CLOSED reasons — are untrusted input; escape them before displaying them anywhere.

```rust
// Illustrative pseudo-Rust — names are real, details simplified.
use futures_util::StreamExt;
use rustic_applesauce::relay::{Nip01Codec, Relay, RequestEvent};
use rustic_applesauce::transport::{managed_socket, ConnectionConfig};

let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
let driver = tokio::spawn(driver);
let relay = Relay::new(Nip01Codec::new(socket)); // still inert

let mut request = relay.request(text_note_filters()).activate();
while let Some(value) = request.next().await {
  match value {
    Ok(RequestEvent::Event(event)) => show(event),
    Ok(RequestEvent::Eose) => break, // terminal: finite request completes
    Ok(RequestEvent::Closed { message }) => break, // relay text: untrusted
    Err(error) => break, // typed timeout, cancellation, or loss
  }
}
relay.shutdown(); driver.await??; // confirms cleanup
```

### Relay groups

`rustic_applesauce::relay::group` fans operations across several relays while keeping every result attributable.

- A `RelayGroup` (aliased as `WebSocketRelayGroup`) runs a request across a fixed member set over a shared pool.
- `DynamicRelayGroup` takes a membership source — an `OperationSpec<Vec<RelayIdentity>, ...>` — shared replay-latest, so membership changes without rebuilding consumer trees.
- Every merged value arrives as `RelayTagged`: the producing relay's `RelayIdentity` travels with the value, so provenance survives the merge.
- Cross-relay duplicates are dropped by a bounded LRU.
- A finite group request completes on a `GroupRequestCondition` — `complete_after_first_eose()`, `all_current_relays_settled()`, or combinations built with `any_condition` and `all_conditions` — configured through `GroupRequestOptions`.

```rust
// Illustrative pseudo-Rust — names are real, details simplified.
use futures_util::StreamExt;
use rustic_applesauce::relay::{
  complete_after_first_eose, GroupRequestOptions, RelayGroup, RelayTagged, RequestEvent,
};

let group = RelayGroup::new(shared_pool(), member_identities())?; // pool + members

let options = GroupRequestOptions::from_config(&group.config())
  .with_condition(complete_after_first_eose());
let mut request = group.request_with_options(text_note_filters(), options).activate();
while let Some(value) = request.next().await {
  match value {
    Ok(RelayTagged { relay, outcome: Ok(RequestEvent::Event(event)) }) => show(relay, event),
    Ok(RelayTagged { outcome: Ok(RequestEvent::Eose), .. }) => break, // first EOSE wins
    Ok(RelayTagged { relay, outcome: Err(error) }) => warn(relay, error), // per-relay
    Err(error) => break, // group-level, e.g. the whole-request timeout
  }
}
```

### The relay pool

`rustic_applesauce::relay::pool` gives the whole application one shared connection per relay.

- `RelayPool::new(factory, PoolConfig)` returns an inert pool plus a single aggregate `PoolDriver` — spawn it once.
- `pool.relay(url)` hands out a cloneable `PooledRelay` for a canonical `RelayIdentity`; every clone shares one connection, no matter how many handles exist.
- `pool.remove(url)` evicts a relay and its connection.
- Pool-wide `subscribe`, `request`, and `publish` convenience operations fan out across the pool's current relays.
- `WebSocketPool` is the ready-made pool: a `RelayPool` built on `WebSocketRelayFactory`.

```rust
// Illustrative pseudo-Rust — names are real, details simplified.
use futures_util::StreamExt;
use rustic_applesauce::relay::{PoolConfig, RelayPool, RequestEvent, WebSocketRelayFactory};

// One pool, one aggregate driver for every connection it owns.
let (pool, driver) = RelayPool::new(WebSocketRelayFactory::default(), PoolConfig::default())?;
let driver = tokio::spawn(driver);
let relay = pool.relay("wss://relay.example.com")?; // cloneable, shared

let mut request = relay.request(text_note_filters()).activate();
while let Some(value) = request.next().await {
  match value {
    Ok(RequestEvent::Event(event)) => show(event),
    Ok(RequestEvent::Eose) => break, // terminal: pooled request completes
    _ => break, // other typed outcomes stay distinct
  }
}
pool.shutdown(); // evicts connections; pooled handles observe it
```

### Tor and SOCKS proxies

`SocksConnector` routes relay connections through a SOCKS5 proxy, such as a local Tor daemon. Set it in `RelayOptions` for one relay or a whole pool.

```rust
use rustic_applesauce::relay::{PoolConfig, RelayOptions, RelayPool, WebSocketRelayFactory};
use rustic_applesauce::transport::SocksConnector;

let tor = SocksConnector::new("socks5h://127.0.0.1:9050")?;
let options = RelayOptions::default().with_socks_proxy(tor); // also raises timeouts for Tor
let config = PoolConfig::default().with_relay_options(options);
let (pool, driver) = RelayPool::new(WebSocketRelayFactory, config)?;
let relay = pool.relay("ws://example.onion")?;
```

- WebSocket connections and the relay's NIP-11 requests both use the proxy, and the proxy resolves hostnames.
- If the proxy fails, the connection fails. It never falls back to a direct connection.
- `SocksConnector::onion_only()` proxies only `.onion` relays. All other relays then see the user's IP address.
- Only relay traffic is proxied. Other HTTP requests, such as NIP-05, Lightning, Blossom and attachments, still connect directly.
- For another transport, implement `TransportConnector` and set `RelayOptions::connector`. Override its `http_client` method too, or NIP-11 requests connect directly.

## Crate map

- `rustic_applesauce::streams` — lazy operations, bounded views, hot sharing, and the operator set.
- `rustic_applesauce::transport` — the managed WebSocket client lifecycle: connect, reconnect, backoff, demand leases.
- `rustic_applesauce::relay` — typed NIP-01 client operations, with `relay::pool` and `relay::group` for multi-relay composition.
- `rustic_applesauce::event` — the `Event`, `Filter`, and `ReplaceKey` value types and their matching and ordering semantics.

The most common names — `Event`, `Filter`, `Driver`, `Source`, and `StreamError` — are re-exported at the crate root.

## Development

```sh
cargo slop
cargo test --all-targets
cargo test --doc
cargo clippy --all-targets -- -D warnings
cargo doc --open
```

### Rust slop gate

Run `cargo slop` from the repository root with Git and stable Rust. CI runs
the same command on pull requests and pushes to `master`. To set the minimum
for both, edit the single integer in [`tools/slop/min-score`](tools/slop/min-score).

The score is the percentage of Rust files with no findings, rounded down.
Meeting the minimum passes. A minimum of 100 requires every file to be clean.
The tool reads tracked and non-ignored untracked `.rs` files, reports each
finding with its path, line and rule, and leaves the sources untouched.

- In all Rust files, it flags `todo!`, `unimplemented!`, `dbg!` and broad
  `allow` attributes for `warnings`, `unused` or `clippy::all`.
- In ordinary line and block comments, it flags conversational filler,
  unfinished notes and prompts, decorative dividers, commented-out Rust
  statements and short comments that repeat the adjacent code. These checks
  also apply to tests and examples. Rustdoc and string literals are skipped.
- In library code, it also flags `.unwrap()`, `.unwrap_err()`, `panic!` and
  direct console printing. Tests, demos and other executables can use those
  patterns without losing points.

For example, `count += 1; // Increment the counter` repeats the operation.
Keep comments that explain a constraint, such as why the count must change
before a waiter wakes. The checks use Rust tokens and specific text patterns,
so a clean score still leaves room for review of the reasoning.

The scanner parses Rust syntax and inspects macro inputs without expanding
macros or compiling the application. Exit code 1 means the score fell below
the minimum. Exit code 2 means the scanner could not produce a valid score.

Event stores, reactive models, relay serving, and non-WebSocket transports are planned for later releases; version 0.1 is the client-side streaming foundation.
