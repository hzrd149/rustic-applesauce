<!-- refreshed: 2026-08-29 -->
# Architecture

**Analysis Date:** 2026-08-29

## System Overview

```text
┌─────────────────────────────────────────────────────────────┐
│                    Application entry points                 │
├──────────────────┬──────────────────┬───────────────────────┤
│ Demo CLI         │ Library API      │ Relay server demos    │
│ `src/main.rs`    │ `src/lib.rs`     │ `src/demos/serve_*`   │
└────────┬─────────┴────────┬─────────┴──────────┬────────────┘
         │                  │                     │
         ▼                  ▼                     ▼
┌─────────────────────────────────────────────────────────────┐
│ Typed NIP-01 client/server and concrete relay backends      │
│ `src/relay/`                                                │
└────────┬───────────────────────────────┬────────────────────┘
         │                               │
         ▼                               ▼
┌───────────────────────────┐  ┌──────────────────────────────┐
│ Socket/transport stack    │  │ Observable state stack       │
│ `src/streams/`            │  │ `src/store/`, `src/memory/` │
│ `src/transport/`          │  │ `src/models/`               │
└─────────────┬─────────────┘  └──────────────┬───────────────┘
              │                               │
              ▼                               ▼
┌───────────────────────────┐  ┌──────────────────────────────┐
│ WebSocket / Unix / child  │  │ In-memory indexes / JSONL   │
│ process / JSONL I/O       │  │ snapshots and change streams│
└───────────────────────────┘  └──────────────────────────────┘
```

## Component Responsibilities

| Component | Responsibility | File |
|-----------|----------------|------|
| Crate facade | Declares compiled modules, compatibility aliases, and primary public re-exports | `src/lib.rs` |
| Demo dispatcher | Parses the demo name and common CLI options, then invokes one async demo | `src/main.rs` |
| Stream contracts | Defines boxed event streams, socket/driver contracts, parent-signal preservation, and multiplex transformation | `src/streams/mod.rs` |
| Connection manager | Owns demand leases, reconnect/backoff, epoch-checked writes, lifecycle state, and bounded fan-out | `src/transport/connection.rs` |
| Socket adapters | Adapts managed WebSocket and Unix transports to the generic `Socket` and `RawRelaySocket` contracts | `src/transport/socket.rs` |
| WebSocket acceptor | Accepts client connections and supplies a cloneable server socket plus explicit per-connection driver | `src/transport/server.rs` |
| NIP-01 client protocol | Encodes/decodes protocol messages and exposes request, subscription, and publish operation streams | `src/relay/protocol.rs` |
| NIP-01 server protocol | Decodes client messages, applies admission policy, runs per-client sessions, and adapts an upstream relay | `src/relay/server.rs` |
| Concrete relay backends | Implements typed relay sockets over an append-only JSONL file and `nak` child processes | `src/relay/backends/jsonl.rs`, `src/relay/backends/nak.rs` |
| Store contracts/adapters | Separates read and write capabilities, publishes ordered changes, and bridges sync stores to async callers | `src/store/mod.rs`, `src/store/sync.rs`, `src/store/adapter.rs` |
| Memory backends | Maintains bounded event indexes and routes events across bounded partitions | `src/memory/event_memory.rs`, `src/memory/routed_event_memory.rs` |
| Functional models | Derives event, matching-set, replaceable-state, and timeline streams from observable stores | `src/models/` |
| Domain values | Defines Nostr `Event`, `Filter`, matching semantics, replacement keys, and ordering helpers | `src/event.rs` |

## Pattern Overview

**Overall:** Statically composed, ports-and-adapters stream architecture with explicit async drivers.

**Key Characteristics:**
- Handles are inert; constructors return a cheap handle and a driver future, and applications explicitly spawn or await the driver (`src/transport/connection.rs`, `src/relay/backends/nak.rs`, `src/relay/backends/jsonl.rs`).
- Generic traits form ports: `Socket`, `RawRelaySocket`, `TypedRelaySocket`, `RelayServerHandler`, `EventStoreBackend`, and sync/async store traits (`src/streams/duplex.rs`, `src/transport/socket.rs`, `src/relay/protocol.rs`, `src/relay/server.rs`, `src/store/`).
- Concrete types preserve lower-layer lifecycle and error values as `Parent` variants rather than erasing them (`src/streams/transform.rs`, `src/relay/protocol.rs`).
- Bounded Tokio channels provide hot fan-out and explicit lag reporting; slow consumers do not stall drivers (`src/transport/connection.rs`, `src/store/sync.rs`, `src/relay/backends/`).
- State projections are functions returning streams, not mutable model objects (`src/models/event.rs`, `src/models/filters.rs`, `src/models/replaceable.rs`, `src/models/timeline.rs`).

## Layers

**Domain Layer:**
- Purpose: Represent events and filters and centralize matching, replaceability, and ordering semantics.
- Location: `src/event.rs`
- Contains: Serializable value types and pure comparison/matching functions.
- Depends on: `serde` and standard collections only.
- Used by: Relay protocol, storage, memory indexes, models, and demos.

**Stream Contract Layer:**
- Purpose: Define the protocol-neutral contracts used to assemble socket layers.
- Location: `src/streams/`
- Contains: `Socket`, `SocketSendError`, `BoxEventStream`, `StreamError`, `ParentSignal`, `MultiplexSocket`, and driver aliases.
- Depends on: `futures-util` only.
- Used by: `src/transport/` and `src/relay/`.

**Transport Layer:**
- Purpose: Own actual connections, lifecycle state, buffering, reconnection, accepted sockets, and frame transport.
- Location: `src/transport/`
- Contains: Managed WebSocket/Unix clients, connector abstraction, server accept stream, and explicit drivers.
- Depends on: Stream contracts, Tokio, tokio-tungstenite, and tokio-util.
- Used by: NIP-01 codecs and demo entry points.

**Relay Layer:**
- Purpose: Add NIP-01 types and operations to raw sockets and bridge incoming clients to typed handlers/backends.
- Location: `src/relay/`
- Contains: Client/server codecs, capability declarations, operation streams, admission/session logic, and JSONL/`nak` adapters.
- Depends on: Domain and transport contracts; concrete backends also depend on filesystem or process I/O.
- Used by: Relay client/server demos and downstream library callers.

**Persistence Layer:**
- Purpose: Provide observable event storage independently of relay transport.
- Location: `src/store/`, `src/memory/`
- Contains: Backend traits, synchronous store wrapper, async worker adapter, bounded memory implementations, and change events.
- Depends on: Domain values, Tokio channels, slotmap, LRU, and standard collections.
- Used by: Functional models and stateful demos.

**Projection Layer:**
- Purpose: Convert a store snapshot plus its ordered future changes into live application state.
- Location: `src/models/`
- Contains: `event`, `matching_events`, `replaceable`, and `timeline` stream constructors.
- Depends on: Async store contracts and domain comparison/matching helpers.
- Used by: `src/demos/watch_demo.rs`, `src/demos/timeline_nak.rs`, and library consumers.

**Application/Demo Layer:**
- Purpose: Compose concrete stacks, drive futures, handle shutdown, and demonstrate behavior.
- Location: `src/main.rs`, `src/demos/`
- Contains: CLI routing and client, server, store, completion, broadcast, and backpressure examples.
- Depends on: The public `nostr_streams` API exposed by `src/lib.rs`.
- Used by: `cargo run -- <demo>`.

## Data Flow

### Client Request Path

1. A demo creates a concrete backend handle and explicitly spawns its driver (`src/demos/relay_websocket.rs:12`, `src/demos/relay_websocket.rs:13`).
2. `MultiplexSocket` preserves backend parent events and `Nip01Codec` converts raw frames to typed `RelayMessage` values (`src/transport/socket.rs:311`, `src/relay/protocol.rs:322`).
3. `Relay::request` allocates an operation ID, subscribes to the hot relay event stream, sends `REQ`, and filters values for that operation (`src/relay/protocol.rs:459`).
4. The transport driver opens on demand, writes the frame only against the active connection epoch, and broadcasts received frames/lifecycle changes (`src/transport/connection.rs:443`, `src/transport/connection.rs:548`).
5. The operation stream yields typed `ReqEvent` values and completes at EOSE for finite requests; dropping the stream attempts a best-effort `CLOSE` (`src/relay/protocol.rs:431`, `src/relay/protocol.rs:459`).
6. The application consumes values, then calls `shutdown` and awaits the driver (`src/demos/relay_websocket.rs:21`, `src/demos/relay_websocket.rs:48`).

### Relay Server Path

1. `websocket_server` binds a listener and yields `AcceptedWebSocket` values with separate socket handles and driver futures (`src/transport/server.rs:86`).
2. A server demo wraps the socket in `Nip01ServerCodec`, combines it with a `RelayServerHandler` and `RelayAdmission`, and creates a session using `serve_relay` (`src/demos/serve_nak.rs:43`).
3. The session decodes `REQ`, `CLOSE`, and `EVENT`, applies admission hooks, and delegates accepted operations to the handler (`src/relay/server.rs`).
4. `RelayHandler` adapts an existing typed `Relay`; capability configuration determines whether unsupported behavior is rejected or emulated (`src/relay/server.rs`, `src/demos/serve_nak.rs:12`).
5. Handler results are encoded as NIP-01 server frames while transport parent values remain visible to the session consumer (`src/relay/server.rs`).

### Store-to-Model Flow

1. A backend such as `EventMemory` is wrapped by `SyncStore`, which adds a bounded broadcast stream of ordered `StoreChange` values (`src/store/backend.rs`, `src/store/sync.rs`).
2. `AsyncStore` owns the complete synchronous store on a dedicated worker thread and communicates through bounded commands plus oneshot replies (`src/store/adapter.rs`).
3. A model subscribes before reading its snapshot, preventing a gap between snapshot and live observation (`src/models/timeline.rs:19`).
4. The model deduplicates changes buffered during the snapshot and emits revised state or an explicit lag/error result (`src/models/timeline.rs`, `src/models/replaceable.rs`).
5. Producers insert events through the separate write capability; `SyncStore` publishes insertions and evictions to every model subscriber (`src/store/mod.rs`, `src/store/sync.rs`).

**State Management:**
- Connection lifecycle is latest-value state over `tokio::sync::watch`; frames and store changes use bounded `broadcast` channels (`src/transport/connection.rs`, `src/store/sync.rs`).
- Driver commands use bounded `mpsc`; individual results use `oneshot`; shutdown and demand use atomics plus `Notify` (`src/transport/connection.rs`, `src/relay/backends/nak.rs`, `src/store/adapter.rs`).
- Memory state is owned inside backends; asynchronous access to a synchronous store is serialized on one dedicated worker thread (`src/memory/`, `src/store/adapter.rs`).

## Key Abstractions

**Socket and Driver:**
- Purpose: Separate cloneable observation/control handles from the future that owns I/O and must be polled.
- Examples: `src/streams/duplex.rs`, `src/streams/driver.rs`, `src/transport/connection.rs`, `src/relay/backends/nak.rs`.
- Pattern: Explicit driver/handle pair with bounded message passing.

**Parent-Preserving Transformer:**
- Purpose: Decode or enrich recognized values while retaining concrete lower-layer state, errors, and lifecycle events.
- Examples: `src/streams/transform.rs`, `src/transport/socket.rs`, `src/relay/protocol.rs`.
- Pattern: Generic enum composition through `ParentSignal`, `MultiplexParent`, and `RelayEvent::Parent`.

**TypedRelaySocket and Relay:**
- Purpose: Normalize wire, JSONL, and child-process backends into request/publish operations while advertising backend capabilities.
- Examples: `src/relay/protocol.rs`, `src/relay/backends/jsonl.rs`, `src/relay/backends/nak.rs`.
- Pattern: Capability-aware port plus operation-stream facade.

**Observable Store Capabilities:**
- Purpose: Keep read/observe and mutation permissions separately expressible for synchronous and asynchronous stores.
- Examples: `src/store/mod.rs`, `src/store/sync.rs`, `src/store/adapter.rs`.
- Pattern: Interface segregation with associated error types and stream-returning observation.

**EventStoreBackend:**
- Purpose: Let `SyncStore` add observation semantics around different indexed storage engines.
- Examples: `src/store/backend.rs`, `src/memory/event_memory.rs`, `src/memory/routed_event_memory.rs`.
- Pattern: Synchronous backend adapter wrapped by a publishing decorator.

**Functional Model Stream:**
- Purpose: Materialize a live projection from snapshot plus subsequent changes without owning a service object.
- Examples: `src/models/event.rs`, `src/models/filters.rs`, `src/models/replaceable.rs`, `src/models/timeline.rs`.
- Pattern: Subscribe-before-snapshot async generator with overlap deduplication.

## Entry Points

**Library API:**
- Location: `src/lib.rs`
- Triggers: Compilation as the `nostr_streams` library or imports by the binary/downstream crates.
- Responsibilities: Declare modules and expose the supported facade, including compatibility aliases such as `connection`, `layered`, and `nip01`.

**Demo CLI:**
- Location: `src/main.rs`
- Triggers: `cargo run -- <demo> [options]`.
- Responsibilities: Parse demo, endpoint, `--publish`, and `--bind`, dispatch one async runner, and print usage for unknown commands.

**Client Compositions:**
- Location: `src/demos/relay_websocket.rs`, `src/demos/relay_unix.rs`, `src/demos/relay_nak.rs`, `src/demos/relay_jsonl.rs`
- Triggers: Corresponding `relay-*` CLI subcommands.
- Responsibilities: Assemble a backend/socket/codec/relay stack, spawn its driver, consume request/publish streams, and shut down cleanly.

**Server Compositions:**
- Location: `src/demos/serve_jsonl.rs`, `src/demos/serve_nak.rs`
- Triggers: `serve-jsonl` and `serve-nak` CLI subcommands.
- Responsibilities: Bind the listener, adapt a backend into a handler, spawn per-connection sessions/drivers, and coordinate shutdown.

**Bench Target:**
- Location: `benches/event_memory.rs`
- Triggers: `cargo bench --bench event_memory`.
- Responsibilities: Measure event-memory operations through Criterion.

## Architectural Constraints

- **Threading:** Tokio drives network, file, process, and session futures; `AsyncStore` additionally owns a synchronous store on one dedicated OS worker thread (`src/store/adapter.rs`).
- **Global state:** There is no mutable process-wide application singleton. Shared state is scoped to cloned handles through `Arc`, atomics, and Tokio channel senders (`src/transport/connection.rs`, `src/relay/backends/`). The operation ID counter in `src/relay/protocol.rs` is atomic.
- **Circular imports:** No circular module chain is designed; dependencies point from applications toward relay/models, then transport/store, then stream/domain primitives. Compatibility re-exports in `src/lib.rs` allow internal imports such as `crate::layered` and `crate::nip01`.
- **Bounded delivery:** Broadcast consumers must handle lag as correctness-relevant state; buffers are intentionally finite (`src/transport/connection.rs`, `src/store/sync.rs`, `src/relay/backends/`).
- **Explicit execution:** Constructing a socket/backend does not run it. Every composition must spawn or await the returned driver (`src/transport/connection.rs`, `src/relay/backends/jsonl.rs`, `src/relay/backends/nak.rs`).
- **Capability visibility:** Adapters must consult `RelayCapabilities`; a backend without EOSE, publish acknowledgements, closed reasons, or multiple filters cannot silently claim those guarantees (`src/relay/protocol.rs`, `src/relay/server.rs`).
- **Crate-root registration:** Every source module used through `crate::streams` must be declared in `src/lib.rs`. The current tree has `src/streams/mod.rs`, while `src/lib.rs` does not declare or re-export `streams`; consequently `cargo check --all-targets` reports unresolved stream-contract imports.

## Anti-Patterns

### Running Work from a Stream Constructor

**What happens:** A socket or backend constructor spawns hidden work, or a returned stream is expected to own a shared connection loop.
**Why it's wrong:** Streams are inert and independently polled; hidden tasks obscure lifecycle, and one subscriber cannot safely own shared I/O.
**Do this instead:** Return a handle/driver pair like `managed_socket`, `nak_socket`, and `jsonl_socket`, then spawn the driver at the application boundary (`src/transport/connection.rs`, `src/relay/backends/`).

### Erasing Lower-Layer Events

**What happens:** A codec drops transport/process/file lifecycle values after decoding application messages.
**Why it's wrong:** Consumers lose reconnect, lag, terminal, and backend diagnostics required to reason about operation correctness.
**Do this instead:** Preserve unconsumed values through `ParentSignal`, `MultiplexParent`, and `RelayEvent::Parent` (`src/streams/transform.rs`, `src/relay/protocol.rs`).

### Reading a Snapshot Before Subscribing

**What happens:** A model queries current store contents and subscribes afterward.
**Why it's wrong:** Inserts between the two actions are missing from both the snapshot and future stream.
**Do this instead:** Subscribe first, query the snapshot second, and deduplicate buffered overlap as the implementations in `src/models/` do.

### Adding an Unregistered Foundational Module

**What happens:** Code imports `crate::streams`, but the crate facade does not declare `pub mod streams` or re-export its contracts.
**Why it's wrong:** The architecture exists in files but is outside Rust's module graph, so dependent transport and relay code cannot compile.
**Do this instead:** Keep `src/lib.rs` synchronized with foundational directories and make compatibility aliases point to the canonical contract exports (`src/lib.rs`, `src/streams/mod.rs`, `src/transport/socket.rs`).

## Error Handling

**Strategy:** Use typed errors at architectural boundaries, retain recoverable lower-layer failures as stream values, and reserve fatal driver errors for broken invariants or unrecoverable task failures.

**Patterns:**
- Implement `Display` and `std::error::Error` for public boundary errors (`src/transport/connection.rs`, `src/transport/server.rs`, `src/store/adapter.rs`).
- Convert bounded-channel lag into explicit stream values/errors instead of silently skipping data (`src/transport/connection.rs`, `src/store/sync.rs`, `src/relay/backends/`).
- Return operation-level errors inside `ReqEvent`, `PublishEvent`, and server-session events so parent lifecycle information remains observable (`src/relay/protocol.rs`, `src/relay/server.rs`).
- Demo applications print errors and coordinate shutdown rather than panicking; assertions and `expect` are mainly used for constructor invariants or immediately established internal invariants (`src/demos/`, `src/relay/backends/nak.rs`).

## Cross-Cutting Concerns

**Logging:** The library exposes structured state/error events and does not bind to a logging framework; demo boundaries use `println!`/`eprintln!` (`src/demos/`, `src/relay/protocol.rs`).
**Validation:** Serde decoding validates JSON shapes, `Filter::matches` centralizes query semantics, constructors assert non-zero buffer capacities, and `RelayAdmission` provides async request/event policy hooks (`src/event.rs`, `src/relay/protocol.rs`, `src/relay/server.rs`).
**Authentication:** Not implemented. `AllowAll` is the active admission policy in server demos; NIP-42 and cryptographic event validation are outside the current layers (`src/relay/server.rs`, `src/demos/serve_jsonl.rs`, `src/demos/serve_nak.rs`).

---

*Architecture analysis: 2026-08-29*
