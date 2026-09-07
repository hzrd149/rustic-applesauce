<!-- GSD:project-start source:PROJECT.md -->

## Project

**Rustic Applesauce**

Rustic Applesauce is an idiomatic Rust reimplementation of the stream-oriented foundations behind the Applesauce TypeScript libraries for Nostr application developers. It takes architectural inspiration from `applesauce-relay` without translating its RxJS API directly, using cleaner Rust primitives and stronger lifecycle, cancellation, backpressure, and performance semantics.

The first release, v0.1, focuses narrowly on reusable stream primitives and a fully stream-based, demand-driven connection pool for Nostr WebSocket relays. Later semantic-version milestones will build higher-level layers, beginning with a central reactive in-memory event store no earlier than v0.2.

**Core Value:** Rust developers can compose reliable Nostr relay operations as lazy streams whose demand, connection lifetime, reconnection, cancellation, and backpressure behavior are explicit and predictable.

### Constraints

- **Runtime**: Tokio-based asynchronous execution — established by the current implementation and appropriate for WebSocket I/O
- **Transport**: Nostr WebSockets only for v0.1 — Unix sockets and non-network backends are deferred
- **Lifecycle**: Connections are demand-driven — consuming operation streams creates demand; loss of demand permits idle shutdown after configurable keep-alive
- **Resource use**: Internal queues and fan-out are bounded — lag and backpressure must be observable rather than hidden behind unbounded buffering
- **API design**: Idiomatic Rust over TypeScript compatibility — Applesauce is a behavioral reference, not an API specification
- **Release discipline**: Each milestone maps to a semantic version and ends release-ready — public docs, examples, metadata, changelog, license, CI, and tests are part of milestone scope
- **Scope control**: Deferred experimental layers may be removed during v0.1 — avoiding compile fixes and churn for code that will be redesigned later

<!-- GSD:project-end -->

<!-- GSD:stack-start source:codebase/STACK.md -->

## Technology Stack

## Languages

- Rust 2024 edition - All library, binary, demo, test, and benchmark code in `src/`, `src/main.rs`, `src/lib.rs`, and `benches/event_memory.rs`; the edition is declared in `Cargo.toml`.
- Markdown - Project usage and architecture guidance in `README.md`.
- TOML - Package and formatting configuration in `Cargo.toml` and `rustfmt.toml`; resolved dependency state in `Cargo.lock`.
- JSON/NDJSON at runtime - NIP-01 wire messages and append-only event records are encoded through `serde_json` in `src/relay/protocol.rs` and `src/relay/backends/jsonl.rs`.

## Runtime

- Native Rust executable/library on Tokio's asynchronous runtime; `#[tokio::main]` initializes the demo binary in `src/main.rs`.
- Development toolchain detected: `rustc 1.95.0` and `cargo 1.95.0`. The repository does not pin a toolchain with `rust-toolchain.toml`, so use a compiler supporting Rust edition 2024.
- Unix-domain socket support in `src/transport/socket.rs` and `src/demos/relay_unix.rs` makes the complete feature set Unix-oriented; WebSocket, JSONL, and in-memory layers are otherwise portable where their dependencies compile.
- Cargo 1.95.0 detected; package manifest is `Cargo.toml`.
- Lockfile: present and committed as `Cargo.lock` (lock format 4).

## Frameworks

- Tokio 1.53.1 - Async runtime, task spawning, networking, filesystem access, subprocesses, timers, signals, and bounded channels throughout `src/`.
- futures-util 0.3.34, tokio-stream 0.1.19, and async-stream 0.3.6 - `Stream`/`Sink` composition, Tokio channel wrappers, and generated asynchronous streams in `src/transport/`, `src/relay/`, `src/store/`, and `src/models/`.
- tokio-tungstenite 0.30.0 - WebSocket clients and servers in `src/transport/connection.rs` and `src/transport/server.rs`; outbound TLS uses rustls with WebPKI roots through the features in `Cargo.toml`.
- Rust built-in test harness - Unit tests are embedded in source modules under `src/`; async tests use `#[tokio::test]`.
- Tokio 1.53.1 `test-util` - Paused-clock and time-advance tests in `src/transport/connection.rs`.
- Criterion 0.7.0 - Non-harness microbenchmarks in `benches/event_memory.rs`, registered by `[[bench]]` in `Cargo.toml`.
- Cargo - Build, test, documentation, lint, run, and benchmark orchestration; commands are documented in `README.md`.
- rustfmt - Formatting configured by `rustfmt.toml` with two-space indentation and otherwise default settings.
- Clippy - Linting is expected via `cargo clippy --all-targets` as documented in `README.md`; no repository-specific Clippy configuration is present.

## Key Dependencies

- tokio 1.53.1 - Execution and I/O foundation; `full` features are enabled in `Cargo.toml`.
- tokio-tungstenite 0.30.0 - Nostr relay WebSocket connectivity and accepted server connections; client-side TLS uses `rustls-tls-webpki-roots` rather than native TLS.
- serde 1.0.229 and serde_json 1.0.151 - Typed Nostr events, filters, and NIP-01 protocol serialization in `src/event.rs` and `src/relay/protocol.rs`; JSONL persistence in `src/relay/backends/jsonl.rs`.
- futures-util 0.3.34 - Generic asynchronous stream/sink abstractions used as the public composition model across `src/lib.rs`.
- tokio-util 0.7.19 - `LinesCodec` framing for newline-delimited Unix socket transport in `src/transport/socket.rs`.
- slotmap 1.1.1 - Stable keys for indexed in-memory events in `src/memory/event_memory.rs`.
- lru 0.16.4 - Bounded deduplication/state tracking used by stream and model implementations under `src/`.
- smallvec 1.15.2 - Small inline collections used to reduce allocation in in-memory routing/query paths under `src/memory/`.
- `nak` executable (external, unversioned) - Optional process-backed Nostr client required by `src/relay/backends/nak.rs`, `src/relay/legacy_nak.rs`, and the `relay-nak`, `timeline-nak`, and `serve-nak` demos.

## Configuration

- No `.env` files or environment-variable reads are present. Runtime options are one command-line positional value plus `--seconds=N` and `--count=N`, parsed manually in `src/main.rs`.
- `src/demos/relay_websocket.rs` accepts a relay URL argument and defaults to `wss://nos.lol`, running until Ctrl-C unless `--seconds=N` bounds it; `src/demos/relay_group.rs` accepts a NIP-66 monitor URL and defaults to `wss://relay.nostr.watch`, with `--count=N` selecting how many discovered relays to query.
- Library-level tuning is expressed with Rust config structs such as `ConnectionConfig` in `src/transport/connection.rs`, `WebSocketServerConfig` in `src/transport/server.rs`, `NakConfig` in `src/relay/backends/nak.rs`, and `JsonlConfig` in `src/relay/backends/jsonl.rs`.
- `Cargo.toml` defines crate metadata, direct dependencies, development dependencies, and the Criterion benchmark target.
- `Cargo.lock` pins the complete dependency graph for reproducible application builds.
- `rustfmt.toml` sets `tab_spaces = 2`.
- No feature flags, build script, workspace members, container configuration, release profile overrides, or CI build definition are detected.

## Platform Requirements

- Rust/Cargo toolchain supporting edition 2024; the detected working toolchain is Rust 1.95.0.
- Network access is needed only for live WebSocket relay demos and dependency retrieval; local unit tests and the Unix/JSONL demos do not require an external service.
- Install `nak` on `PATH`, or provide a custom `NakConfig::program` from library code, for the process-backed integrations in `src/relay/backends/nak.rs`.
- A Unix-like OS is required to compile/run `tokio::net::UnixStream` and `UnixListener` usages in `src/transport/socket.rs` and `src/demos/relay_unix.rs` without conditional compilation.
- No production deployment target or packaging is defined. The crate builds a native `nostr-streams` binary from `src/main.rs` and a reusable library from `src/lib.rs`.
- The server demos in `src/demos/serve_jsonl.rs` and `src/demos/serve_nak.rs` provide plain `ws://` listeners only. Production operation requires an external TLS terminator and additional policy/security layers noted in `README.md`.

<!-- GSD:stack-end -->

<!-- GSD:conventions-start source:CONVENTIONS.md -->

## Conventions

## Naming Patterns

- Use lowercase `snake_case.rs` for modules and implementation files, such as `src/memory/event_memory.rs`, `src/transport/connection.rs`, and `src/relay/legacy_nak.rs`.
- Use `mod.rs` as the public boundary for multi-file subsystems, as in `src/memory/mod.rs`, `src/store/mod.rs`, `src/relay/mod.rs`, and `src/transport/mod.rs`.
- Keep tests inside the implementation file by default; use a sibling `tests.rs` only when a subsystem's test suite is large enough to separate, as `src/models/mod.rs` does with `src/models/tests.rs`.
- Use `snake_case` names that describe behavior or construction: `compare_events_newest_first`, `candidate_wins`, `managed_socket_with_connector`, and `matching_events` in `src/event.rs`, `src/transport/connection.rs`, and `src/models/mod.rs`.
- Name constructors `new` and configuration variants `with_<property>`, as with `AsyncStore::new` and `AsyncStore::with_command_capacity` in `src/store/adapter.rs`.
- Name boolean queries with predicates such as `matches`, `contains`, `is_empty`, or `is_open`; examples are in `src/event.rs`, `src/memory/event_memory.rs`, and `src/transport/connection.rs`.
- In tests, name cases as complete behavior statements such as `completed_insert_is_visible_and_published` in `src/store/adapter.rs` and `timeline_reconciles_insert_buffered_during_async_snapshot` in `src/models/tests.rs`.
- Use short conventional names only for tightly scoped domain values (`id`, `url`, `event`, `filter`); otherwise use intent-revealing `snake_case` such as `command_capacity`, `query_gate`, `change_capacity`, and `tail_poll_interval` in `src/store/adapter.rs`, `src/models/tests.rs`, and `src/relay/backends/jsonl.rs`.
- Prefix intentionally unused bindings with `_`, such as `_peer` and `_url` in test doubles in `src/transport/connection.rs`.
- Use uppercase `SCREAMING_SNAKE_CASE` for statics, such as `NEXT_PATH` in `src/relay/backends/jsonl.rs`.
- Use `UpperCamelCase` for structs, enums, traits, and type aliases: `Event`, `ModelError`, `AsyncEventStore`, `StoreInsertOutcome`, and `BoxTransport` in `src/event.rs`, `src/models/mod.rs`, `src/store/mod.rs`, and `src/transport/connection.rs`.
- Name error types with an `Error` suffix and event enums with an `Event` suffix, as in `AsyncStoreError`, `ConnectionError`, `ReqEvent`, and `JsonlFileEvent` in `src/store/adapter.rs`, `src/transport/connection.rs`, `src/relay/protocol.rs`, and `src/relay/backends/jsonl.rs`.
- Name test doubles with `Fake` or a behavior adjective (`FakeTransport`, `FakeConnector`, `PendingConnector`) as demonstrated in `src/transport/connection.rs`.

## Code Style

- Use `rustfmt` with the repository override `tab_spaces = 2` from `rustfmt.toml`; all blocks and continuation indentation should be two spaces.
- Run `cargo fmt --all` before handing off changes. The current `cargo fmt --all -- --check` reports an import wrapping difference in `src/transport/socket.rs`, so contributors should format that file rather than copying its current wrapping.
- Prefer trailing commas in multiline literals, calls, imports, and match arms, as shown throughout `src/models/tests.rs` and `src/transport/connection.rs`.
- Let rustfmt choose line wrapping; use method chains one operation per line when they exceed the configured width, as in `Filter::matches` in `src/event.rs`.
- Use standard Rust compiler lints plus `cargo clippy --all-targets`, the command documented in `README.md`.
- No repository-specific `clippy.toml`, deny list, crate-level `#![deny(...)]`, or CI lint configuration is present. Do not introduce broad `#[allow(...)]` attributes without documenting the local reason.
- Keep code warning-free under `cargo clippy --all-targets`; compilation currently fails before linting because `src/lib.rs` does not expose `src/streams/mod.rs` and several modules import stream abstractions through the incompatible `crate::layered` alias.

## Import Organization

- Keep imports at module scope, and add test-only imports inside `#[cfg(test)] mod tests` so production builds do not acquire test dependencies, as in `src/event.rs` and `src/transport/connection.rs`.
- Use the crate root's compatibility re-exports (`crate::connection`, `crate::layered`, `crate::nip01`) only where the compatibility API is deliberate; these aliases are declared in `src/lib.rs`.
- Prefer canonical internal subsystem paths for new code (`crate::transport::connection`, `crate::transport::socket`, `crate::relay::protocol`, and `crate::streams`) to avoid confusing compatibility aliases with ownership. Ensure `src/lib.rs` declares any root module before importing it.
- The crate has no Cargo path alias mechanism; external consumers import the package as `rustic_applesauce`. Demos are compiled into the binary rather than the library, so they too must use `use rustic_applesauce::...` and never `crate::...`, as shown in `src/demos/*.rs`.

## Error Handling

- Return typed `Result` values from fallible library operations. Define domain-specific enums such as `ModelError` in `src/models/mod.rs`, `AsyncStoreError` in `src/store/adapter.rs`, and `ConnectionError` in `src/transport/connection.rs`.
- Implement `fmt::Display` and `std::error::Error` manually for public error types, preserving the source category in enum variants; follow `AsyncStoreError` in `src/store/adapter.rs` and `ModelError` in `src/models/mod.rs`.
- Convert errors at abstraction boundaries with `map_err` and propagate with `?`, as in `AsyncStore::request`, `AsyncEventStore::get`, and `AsyncEventStoreWrite::insert` in `src/store/adapter.rs`.
- Represent recoverable stream failures as stream items rather than logging or panicking. `ModelError::Changes` in `src/models/mod.rs`, `StreamError` usage in `src/transport/connection.rs`, and parent/decode events in `src/relay/protocol.rs` establish this pattern.
- Use `assert!` for programmer-invalid configuration such as zero channel capacities in `src/store/adapter.rs`, `src/store/sync.rs`, `src/transport/connection.rs`, and `src/relay/backends/jsonl.rs`.
- Reserve `expect` for invariant/setup failures that cannot be returned through the API, such as worker-thread creation in `src/store/adapter.rs`. In production library paths, avoid `unwrap`; it is primarily acceptable in tests and demos where failure should abort the scenario.
- Ignore send failures explicitly with `let _ = ...` only when receiver shutdown makes the result irrelevant, as in the worker reply paths in `src/store/adapter.rs`.

## Logging

- Keep reusable library modules under `src/event.rs`, `src/memory/`, `src/models/`, `src/store/`, `src/relay/`, and `src/transport/` free of routine console output; expose state and failures as return values or event streams.
- Use `println!` for demo progress and protocol events and `eprintln!` for operational failures, following `src/demos/relay_common.rs` and `src/demos/relay_group.rs`.
- Prefix demo output with a stable bracketed component label such as `[demo]`, `[conn]`, `[sub]`, `[req]`, `[discovery]`, `[summary]`, or `[driver]`, following `src/demos/relay_common.rs`.

## Comments

- Use `//!` module documentation to state the module's abstraction and scope, as in `src/lib.rs`, `src/event.rs`, `src/models/mod.rs`, and `src/transport/socket.rs`.
- Use comments to explain protocol semantics, concurrency invariants, compatibility boundaries, and non-obvious ordering—not to narrate ordinary syntax. The compatibility note in `src/lib.rs` and matching semantics in `src/event.rs` are representative.
- Keep implementation comments adjacent to the invariant they protect; document why bounded channels, epochs, snapshot ordering, or ignored sends are correct when modifying `src/transport/connection.rs`, `src/models/`, or `src/store/adapter.rs`.
- Not applicable. Use Rust doc comments (`///`) for every public type, field, trait, and function. Public API documentation patterns are visible in `src/event.rs`, `src/store/mod.rs`, and `src/transport/connection.rs`.
- Include intra-doc links such as [`Filter::matches`] and fenced `rust,no_run` examples when they materially improve API usage, following `src/event.rs` and `README.md`.

## Function Design

## Module Design

<!-- GSD:conventions-end -->

<!-- GSD:architecture-start source:ARCHITECTURE.md -->

## Architecture

## System Overview

```text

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

- Handles are inert; constructors return a cheap handle and a driver future, and applications explicitly spawn or await the driver (`src/transport/connection.rs`, `src/relay/backends/nak.rs`, `src/relay/backends/jsonl.rs`).
- Generic traits form ports: `Socket`, `RawRelaySocket`, `TypedRelaySocket`, `RelayServerHandler`, `EventStoreBackend`, and sync/async store traits (`src/streams/duplex.rs`, `src/transport/socket.rs`, `src/relay/protocol.rs`, `src/relay/server.rs`, `src/store/`).
- Concrete types preserve lower-layer lifecycle and error values as `Parent` variants rather than erasing them (`src/streams/transform.rs`, `src/relay/protocol.rs`).
- Bounded Tokio channels provide hot fan-out and explicit lag reporting; slow consumers do not stall drivers (`src/transport/connection.rs`, `src/store/sync.rs`, `src/relay/backends/`).
- State projections are functions returning streams, not mutable model objects (`src/models/event.rs`, `src/models/filters.rs`, `src/models/replaceable.rs`, `src/models/timeline.rs`).

## Layers

- Purpose: Represent events and filters and centralize matching, replaceability, and ordering semantics.
- Location: `src/event.rs`
- Contains: Serializable value types and pure comparison/matching functions.
- Depends on: `serde` and standard collections only.
- Used by: Relay protocol, storage, memory indexes, models, and demos.
- Purpose: Define the protocol-neutral contracts used to assemble socket layers.
- Location: `src/streams/`
- Contains: `Socket`, `SocketSendError`, `BoxEventStream`, `StreamError`, `ParentSignal`, `MultiplexSocket`, and driver aliases.
- Depends on: `futures-util` only.
- Used by: `src/transport/` and `src/relay/`.
- Purpose: Own actual connections, lifecycle state, buffering, reconnection, accepted sockets, and frame transport.
- Location: `src/transport/`
- Contains: Managed WebSocket/Unix clients, connector abstraction, server accept stream, and explicit drivers.
- Depends on: Stream contracts, Tokio, tokio-tungstenite, and tokio-util.
- Used by: NIP-01 codecs and demo entry points.
- Purpose: Add NIP-01 types and operations to raw sockets and bridge incoming clients to typed handlers/backends.
- Location: `src/relay/`
- Contains: Client/server codecs, capability declarations, operation streams, admission/session logic, and JSONL/`nak` adapters.
- Depends on: Domain and transport contracts; concrete backends also depend on filesystem or process I/O.
- Used by: Relay client/server demos and downstream library callers.
- Purpose: Provide observable event storage independently of relay transport.
- Location: `src/store/`, `src/memory/`
- Contains: Backend traits, synchronous store wrapper, async worker adapter, bounded memory implementations, and change events.
- Depends on: Domain values, Tokio channels, slotmap, LRU, and standard collections.
- Used by: Functional models and stateful demos.
- Purpose: Convert a store snapshot plus its ordered future changes into live application state.
- Location: `src/models/`
- Contains: `event`, `matching_events`, `replaceable`, and `timeline` stream constructors.
- Depends on: Async store contracts and domain comparison/matching helpers.
- Used by: `src/demos/watch_demo.rs`, `src/demos/timeline_nak.rs`, and library consumers.
- Purpose: Compose concrete stacks, drive futures, handle shutdown, and demonstrate behavior.
- Location: `src/main.rs`, `src/demos/`
- Contains: CLI routing plus `relay_common.rs` (shared stream printers), `relay_websocket.rs` (single-relay request/publish), and `relay_group.rs` (NIP-66 relay discovery followed by one multi-relay group request).
- Depends on: The public `rustic_applesauce` API exposed by `src/lib.rs`.
- Used by: `cargo run -- <demo>`.
- Adding a demo takes three edits and no `Cargo.toml` change, because `autobins = false` and exactly one binary target is retained: write `src/demos/<name>.rs` exposing `pub async fn run(...)`, declare `pub mod <name>;` in `src/demos/mod.rs`, then add a `match` arm and a usage line in `src/main.rs`.

## Data Flow

### Client Request Path

### Relay Server Path

### Store-to-Model Flow

- Connection lifecycle is latest-value state over `tokio::sync::watch`; frames and store changes use bounded `broadcast` channels (`src/transport/connection.rs`, `src/store/sync.rs`).
- Driver commands use bounded `mpsc`; individual results use `oneshot`; shutdown and demand use atomics plus `Notify` (`src/transport/connection.rs`, `src/relay/backends/nak.rs`, `src/store/adapter.rs`).
- Memory state is owned inside backends; asynchronous access to a synchronous store is serialized on one dedicated worker thread (`src/memory/`, `src/store/adapter.rs`).

## Key Abstractions

- Purpose: Separate cloneable observation/control handles from the future that owns I/O and must be polled.
- Examples: `src/streams/duplex.rs`, `src/streams/driver.rs`, `src/transport/connection.rs`, `src/relay/backends/nak.rs`.
- Pattern: Explicit driver/handle pair with bounded message passing.
- Purpose: Decode or enrich recognized values while retaining concrete lower-layer state, errors, and lifecycle events.
- Examples: `src/streams/transform.rs`, `src/transport/socket.rs`, `src/relay/protocol.rs`.
- Pattern: Generic enum composition through `ParentSignal`, `MultiplexParent`, and `RelayEvent::Parent`.
- Purpose: Normalize wire, JSONL, and child-process backends into request/publish operations while advertising backend capabilities.
- Examples: `src/relay/protocol.rs`, `src/relay/backends/jsonl.rs`, `src/relay/backends/nak.rs`.
- Pattern: Capability-aware port plus operation-stream facade.
- Purpose: Keep read/observe and mutation permissions separately expressible for synchronous and asynchronous stores.
- Examples: `src/store/mod.rs`, `src/store/sync.rs`, `src/store/adapter.rs`.
- Pattern: Interface segregation with associated error types and stream-returning observation.
- Purpose: Let `SyncStore` add observation semantics around different indexed storage engines.
- Examples: `src/store/backend.rs`, `src/memory/event_memory.rs`, `src/memory/routed_event_memory.rs`.
- Pattern: Synchronous backend adapter wrapped by a publishing decorator.
- Purpose: Materialize a live projection from snapshot plus subsequent changes without owning a service object.
- Examples: `src/models/event.rs`, `src/models/filters.rs`, `src/models/replaceable.rs`, `src/models/timeline.rs`.
- Pattern: Subscribe-before-snapshot async generator with overlap deduplication.

## Entry Points

- Location: `src/lib.rs`
- Triggers: Compilation as the `nostr_streams` library or imports by the binary/downstream crates.
- Responsibilities: Declare modules and expose the supported facade, including compatibility aliases such as `connection`, `layered`, and `nip01`.
- Location: `src/main.rs`
- Triggers: `cargo run -- <demo> [options]`.
- Responsibilities: Parse demo, endpoint, `--seconds=N`, and `--count=N`, dispatch one async runner, and print usage for unknown commands.
- Location: `src/demos/relay_websocket.rs`
- Triggers: The `relay-websocket` CLI subcommand.
- Responsibilities: Assemble a socket/codec/relay stack, spawn its driver, hold one live subscription across transport sessions by re-activating the inert factory through `OperationSpec::retry`, report lifecycle and construction-cooldown transitions, and shut down cleanly.
- Location: `src/demos/relay_group.rs`
- Triggers: The `relay-group` CLI subcommand.
- Responsibilities: Spawn one `PoolDriver`, read kind 30166 discovery events from a NIP-66 monitor, select relays at random, run a single `RelayGroup::request` under the default first-EOSE-plus-grace completion policy, and report per-relay provenance before shutdown.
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

### Erasing Lower-Layer Events

### Reading a Snapshot Before Subscribing

### Adding an Unregistered Foundational Module

## Error Handling

- Implement `Display` and `std::error::Error` for public boundary errors (`src/transport/connection.rs`, `src/transport/server.rs`, `src/store/adapter.rs`).
- Convert bounded-channel lag into explicit stream values/errors instead of silently skipping data (`src/transport/connection.rs`, `src/store/sync.rs`, `src/relay/backends/`).
- Return operation-level errors inside `ReqEvent`, `PublishEvent`, and server-session events so parent lifecycle information remains observable (`src/relay/protocol.rs`, `src/relay/server.rs`).
- Demo applications print errors and coordinate shutdown rather than panicking; assertions and `expect` are mainly used for constructor invariants or immediately established internal invariants (`src/demos/`, `src/relay/backends/nak.rs`).

## Cross-Cutting Concerns

<!-- GSD:architecture-end -->

<!-- GSD:skills-start source:skills/ -->

## Project Skills

No project skills found. Add skills to any of: `.claude/skills/`, `.agents/skills/`, `.cursor/skills/`, `.github/skills/`, or `.codex/skills/` with a `SKILL.md` index file.
<!-- GSD:skills-end -->

<!-- GSD:workflow-start source:GSD defaults -->

## GSD Workflow Enforcement

Before using Edit, Write, or other file-changing tools, start work through a GSD command so planning artifacts and execution context stay in sync.

Use these entry points:

- `/gsd-quick` for small fixes, doc updates, and ad-hoc tasks
- `/gsd-debug` for investigation and bug fixing
- `/gsd-execute-phase` for planned phase work

Do not make direct repo edits outside a GSD workflow unless the user explicitly asks to bypass it.
<!-- GSD:workflow-end -->

<!-- GSD:profile-start -->

## Developer Profile

> Profile not yet configured. Run `/gsd-profile-user` to generate your developer profile.
> This section is managed by `generate-claude-profile` -- do not edit manually.
<!-- GSD:profile-end -->
