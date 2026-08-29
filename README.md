# rust-streams

A learning project: re-creating the [`Relay` class from
applesauce](../applesauce/packages/relay/src/relay.ts) in Rust, to learn
Rust's async and stream primitives the same way the original teaches you
rxjs.

The reference implementation to read side-by-side is
`../applesauce/packages/relay/src/relay.ts` (and `types.ts` for the message
shapes).

## Quickstart

```sh
cargo test
cargo clippy --all-targets
cargo run -- relay-unix
cargo doc --open
```

## The concept map

Everything in the left column has a named counterpart in `src/streams/`, which
is generic and knows nothing about Nostr:

| rxjs (applesauce Relay)              | Rust (this crate)                                 |
|--------------------------------------|---------------------------------------------------|
| `Observable<T>`                      | `futures_util::Stream<Item = T>`, boxed as `BoxStream<T>` |
| `Observer<T>`                        | `streams::Sender`                                 |
| subscribing to an `Observable`       | `streams::Source::events()`                       |
| `Subject` (`message$`)               | `streams::Multicast<T>`                           |
| `BehaviorSubject<Status>` (`status$`) | `streams::Latest<T>`                             |
| `ReplaySubject<T>`                   | `streams::Replay<T>`                              |
| `WebSocketSubject` (one shared socket) | `streams::Duplex` + an explicit `streams::Driver` |
| `Promise` / `firstValueFrom(...)`    | `async fn ... -> Result<T>` (a `Future`)          |
| `filter` / `map` / `takeWhile`       | `StreamExt::filter` / `.map` / `.take_while`      |
| `startWith` / `distinctUntilChanged` | `streams::start_with` / `distinct_until_changed`  |
| `combineLatest` / `withLatestFrom`   | `streams::combine_latest` / `with_latest_from`    |
| `switchMap`                          | `streams::switch_map`                             |
| `share()` / `shareReplay(n)`         | `streams::share` / `share_replay` — each returns a driver |
| `retry({ delay })`                   | `streams::retry(factory, attempts)`               |
| unsubscribing a `Subscription`       | dropping the stream (runs `Drop`)                 |
| `timeout(...)`                       | `tokio::time::timeout(...)`                       |

Three semantic differences worth internalizing early:

- **Hot vs cold.** An rxjs observable is *cold*: subscribing starts the work.
  A Rust `Stream` is inert — whoever polls it drives it. The shared socket
  can't live in a `Stream`, so it lives in an explicit driver future that the
  application may spawn, and streams are just *views* over its channels. This
  is why `share` and `share_replay` return a `Driver` and rxjs `share()` does
  not: someone has to poll the cold source, and this crate never picks for you.
- **Backpressure.** rxjs buffers unboundedly for slow subscribers; `Multicast`
  and `Replay` are bounded and report loss as `StreamError::Lagged { missed }`.
  `Latest` cannot lag — it holds one value, so slow subscribers skip. The
  `broadcast` demo shows the trade-off.
- **Resubscription.** rxjs `retry` works because an `Observable` is a cold
  factory. A Rust `Stream` is single-use, so `streams::retry` takes an explicit
  `FnMut() -> Stream` factory instead.

## Tour of the crate

| File                | What's in it |
|---------------------|--------------|
| `src/streams/`      | Generic, Nostr-free stream layer: `Source`/`Sender`/`Duplex` traits, the `Multicast`/`Latest`/`Replay` hot sources, and the rxjs-style operators |
| `src/transport/connection.rs` | Demand leases, reconnect/backoff, epoch-checked sends, and loss-detecting multicast events |
| `src/transport/socket.rs` | Frame-splitting `RawRelaySocket` contract, WebSocket client, and Unix socket layers |
| `src/transport/server.rs` | Accepted WebSocket connections and explicit per-connection drivers |
| `src/relay/protocol.rs` | Typed NIP-01 messages, client codec, and `req`, `request`, and `publish` streams |
| `src/relay/server.rs` | Server codec, admission hooks, handlers, sessions, and existing-relay adapter |
| `src/relay/backends/` | JSONL and `nak` typed relay backends |
| `src/relay/legacy_nak.rs` | Original event-only `nak req` adapter retained for compatibility |
| `src/event.rs`      | Nostr events and NIP-01/NIP-91 filters |
| `src/memory/`       | Bounded indexed and routed event-memory backends |
| `src/store/`        | Sync/async observable-store traits, ordered changes, and the sync-to-async adapter |
| `src/models/`       | Functional event, replaceable, matching-event, and timeline streams |

## Observable event stores

`SyncEventStore` and `AsyncEventStore` are the minimal observation primitives:
they read existing state and establish an ordered stream of future
`StoreChange::Inserted` and `StoreChange::Evicted` values. Mutation lives in
the separate `SyncEventStoreWrite` and `AsyncEventStoreWrite` capabilities.

`SyncStore<B>` adds change publication to an `EventStoreBackend` such as
`EventMemory` or `RoutedEventMemory`. `AsyncStore<S>` owns any complete sync
store on a dedicated worker thread and exposes the same reads asynchronously.
Native async databases can implement `AsyncEventStore` directly.

All higher-level state is functional composition over that primitive:

```rust,no_run
use nostr_streams::{
  AsyncStore, EventMemory, Filter, SyncStore, TimelineOptions, timeline,
};
use std::num::NonZeroUsize;

let memory = EventMemory::new(
  NonZeroUsize::new(10_000).unwrap(),
  NonZeroUsize::new(64).unwrap(),
);
let store = AsyncStore::new(SyncStore::new(memory, 256));
let timeline = timeline(store, vec![Filter::default()], TimelineOptions::default());
# let _ = timeline;
```

The model functions subscribe before reading their snapshot and deduplicate
overlap buffered during the read. Change delivery is bounded and best-effort;
lag is returned as an error instead of silently leaving maintained state stale.

## Connection foundation

Creating a socket is inert. The caller explicitly decides where the driver
runs, and creating a subscription or lease supplies the demand that makes it
connect:

```rust,no_run
use nostr_streams::{ConnectionConfig, SocketFrame, managed_socket};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (socket, driver) = managed_socket(
  "wss://relay.example.com",
  ConnectionConfig::default(),
);
let driver = tokio::spawn(driver);

let events = socket.subscribe();
let epoch = events.wait_open().await?;
events
  .send(epoch, SocketFrame::Text(r#"["REQ","demo",{}]"#.into()))
  .await?;

drop(events); // last demand starts the configured idle timeout
socket.shutdown();
driver.await??;
# Ok(())
# }
```

`SocketEvents` is a hot bounded stream. A slow consumer receives
`StreamError::Lagged { missed }`; it never stalls the WebSocket or other
consumers. Every successful connection has a new epoch, and sends require the
expected epoch, so the transport layer cannot accidentally replay opaque
messages after reconnecting.

## Layered relays

The backend stays visible in every operation's concrete return type. A
successful NIP-01 parse replaces its raw frame, while parent connection,
process, lag, and error values remain in the stream:

```rust,no_run
use futures_util::StreamExt;
use nostr_streams::{
  ConnectionConfig, Filter, MultiplexSocket, Nip01Codec, Relay, ReqEvent,
  websocket_socket,
};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (socket, driver) = websocket_socket(
  "wss://relay.example.com",
  ConnectionConfig::default(),
);
let driver = tokio::spawn(driver);
let relay = Relay::new(Nip01Codec::new(MultiplexSocket::new(socket)));
let mut request = relay.request(vec![Filter {
  kinds: Some(vec![1]),
  limit: Some(20),
  ..Filter::default()
}]);

while let Some(value) = request.next().await {
  match value {
    ReqEvent::Event(event) => println!("{}", event.content),
    ReqEvent::Parent(parent) => println!("parent state: {parent:?}"),
    ReqEvent::Completed => break,
    _ => {}
  }
}

relay.shutdown();
driver.await??;
# Ok(())
# }
```

Replace `websocket_socket` with `unix_socket` to use newline-delimited JSON
over a Unix-domain socket. `nak_socket` is already typed at the NIP-01 level,
so its stack is `Relay::new(MultiplexSocket::new(socket))`; its capability set
states that genuine EOSE, CLOSED reasons, and publish acknowledgements are not
available from the CLI.

The next layers are NIP-42 authentication, liveness checks, NIP-11 metadata,
relay pools, and application-level retry/timeout policies.

## Handy commands

```sh
cargo test --workspace      # unit + doc tests
cargo clippy --all-targets  # lints (currently clean — keep it that way)
cargo doc --open            # rendered docs incl. the concept map

# Layered relay demos
cargo run -- relay-unix
cargo run -- relay-websocket
cargo run -- relay-websocket wss://relay.damus.io --publish
cargo run -- relay-nak wss://nos.lol
cargo run -- relay-nak wss://nos.lol --publish
cargo run -- timeline-nak wss://nos.lol
cargo run -- relay-jsonl
cargo run -- relay-jsonl ./events.jsonl --publish

# Relay servers (default bind: [::]:7777, all IPv6 interfaces)
cargo run -- serve-jsonl
cargo run -- serve-jsonl ./events.jsonl --bind 127.0.0.1:9000
cargo run -- serve-nak wss://nos.lol --bind '[::]:9000'
```

`relay-unix` is entirely local and exercises request plus publish. The live
WebSocket and `nak` demos are read-only unless `--publish` is supplied; that
option republishes the signed event fetched by the request. `relay-nak`
requires the `nak` executable on `PATH`.

`timeline-nak` establishes a functional timeline subscription before opening
the relay request, inserts each kind-1 event returned by `nak` into the
observable store, and prints every newest-first timeline revision. It also
requires the `nak` executable on `PATH`.

The JSONL backend stores one bare Nostr event object per line. A finite
`request()` scans the file in append order, while `req()` continues following
lines appended by this process or another process.

## Serving relays

The serving side mirrors the reading stack. `websocket_server` is a
single-consumer stream of accepted connections. Each connection supplies a
cloneable `ServerWebSocket` and an explicit driver; `Nip01ServerCodec` replaces
valid frames with typed client messages, and `serve_relay` connects them to any
`RelayServerHandler` while retaining transport and backend parent values.

`RelayHandler` adapts an existing `Relay`, so the JSONL server uses the same
backend as the client examples. Backends without real EOSE or publish ACK
capabilities are rejected by default. The `serve-nak` demo explicitly opts into
the snapshot-plus-buffered-tail compatibility layer and maps `nak` exit status
to NIP-01 acknowledgements.

Run a server in one terminal and use the existing client in another:

```sh
cargo run -- serve-jsonl ./events.jsonl
cargo run -- relay-websocket ws://127.0.0.1:7777
```

The first stage intentionally leaves TLS termination, NIP-11 metadata, NIP-42
authentication, rate limiting, and cryptographic event validation to later
composable layers. `RelayAdmission` is the async policy hook for rejecting
typed requests or events before they reach a backend.
