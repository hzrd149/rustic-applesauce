# Codebase Structure

**Analysis Date:** 2026-08-29

## Directory Layout

```text
rustic-applesauce/
├── Cargo.toml                 # Crate metadata, dependencies, and benchmark target
├── Cargo.lock                 # Locked Rust dependency graph
├── README.md                  # Concept map, API tour, and runnable examples
├── rustfmt.toml               # Rust formatting configuration
├── benches/
│   └── event_memory.rs        # Criterion benchmark for memory storage
├── data/
│   └── events.jsonl           # Local append-only event dataset used by JSONL flows
└── src/
    ├── lib.rs                 # Library module graph and public facade
    ├── main.rs                # Tokio demo CLI entry point
    ├── event.rs               # Core Event/Filter domain values and pure semantics
    ├── streams/               # Protocol-neutral stream/socket/driver contracts
    ├── transport/             # Managed connections and client/server socket adapters
    ├── relay/                 # NIP-01 client/server protocol and relay backends
    │   └── backends/          # JSONL and nak typed relay implementations
    ├── store/                 # Observable store traits, decorator, and async adapter
    ├── memory/                # Bounded indexed in-memory backend implementations
    ├── models/                # Functional live projections over observable stores
    └── demos/                 # CLI compositions and teaching examples
```

## Directory Purposes

**`src/streams/`:**
- Purpose: Supply the lowest-level, protocol-neutral contracts for the socket stack.
- Contains: Small modules split by responsibility: read streams, duplex handles, explicit drivers, and parent-preserving transformations.
- Key files: `src/streams/mod.rs`, `src/streams/read.rs`, `src/streams/duplex.rs`, `src/streams/driver.rs`, `src/streams/transform.rs`.

**`src/transport/`:**
- Purpose: Implement real client and server transports without Nostr protocol knowledge.
- Contains: Demand-driven connection state machine, WebSocket/Unix socket adapters, and accepted WebSocket connection drivers.
- Key files: `src/transport/connection.rs`, `src/transport/socket.rs`, `src/transport/server.rs`, `src/transport/mod.rs`.

**`src/relay/`:**
- Purpose: Implement typed NIP-01 client operations, server sessions, and backend adapters.
- Contains: Message codecs, capability-aware `Relay`, server handler/admission abstractions, compatibility adapter, and concrete backends.
- Key files: `src/relay/protocol.rs`, `src/relay/server.rs`, `src/relay/legacy_nak.rs`, `src/relay/mod.rs`.

**`src/relay/backends/`:**
- Purpose: Implement typed relay sockets over non-wire resources.
- Contains: Append-only JSONL filesystem driver and `nak` child-process driver.
- Key files: `src/relay/backends/jsonl.rs`, `src/relay/backends/nak.rs`, `src/relay/backends/mod.rs`.

**`src/store/`:**
- Purpose: Define observation and mutation capabilities and adapt storage engines across sync/async boundaries.
- Contains: Public traits, change types/helpers, backend port, synchronous publishing wrapper, and dedicated-thread async adapter.
- Key files: `src/store/mod.rs`, `src/store/change.rs`, `src/store/backend.rs`, `src/store/sync.rs`, `src/store/adapter.rs`.

**`src/memory/`:**
- Purpose: Store and index bounded Nostr events in memory.
- Contains: Single-memory implementation and routed/partitioned memory implementation.
- Key files: `src/memory/event_memory.rs`, `src/memory/routed_event_memory.rs`, `src/memory/mod.rs`.

**`src/models/`:**
- Purpose: Build live application state as streams over observable stores.
- Contains: Single-event, matching-set, replaceable-event, and newest-first timeline projections plus shared model errors.
- Key files: `src/models/event.rs`, `src/models/filters.rs`, `src/models/replaceable.rs`, `src/models/timeline.rs`, `src/models/mod.rs`.

**`src/demos/`:**
- Purpose: Compose library layers into runnable examples and smoke-test architectural usage.
- Contains: Relay clients, relay servers, store/model flows, channel semantics examples, and shared request/publish printing.
- Key files: `src/demos/mod.rs`, `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs`, `src/demos/serve_jsonl.rs`, `src/demos/timeline_nak.rs`.

**`benches/`:**
- Purpose: Hold non-test performance harnesses registered in `Cargo.toml`.
- Contains: Criterion benchmark targets.
- Key files: `benches/event_memory.rs`.

**`data/`:**
- Purpose: Hold local runtime data for filesystem-backed demonstrations.
- Contains: Bare Nostr event objects, one JSON object per line.
- Key files: `data/events.jsonl`.

## Key File Locations

**Entry Points:**
- `src/lib.rs`: Library root, module declarations, compatibility aliases, and public facade.
- `src/main.rs`: Async binary entry point and demo subcommand dispatcher.
- `benches/event_memory.rs`: Criterion benchmark entry point.

**Configuration:**
- `Cargo.toml`: Package identity, Rust edition, runtime dependencies, dev dependencies, and benchmark registration.
- `Cargo.lock`: Reproducible dependency resolution.
- `rustfmt.toml`: Formatting policy for Rust sources.
- `README.md`: Supported compositions, conceptual constraints, and canonical commands.

**Core Logic:**
- `src/event.rs`: Domain rules shared by all layers.
- `src/streams/mod.rs`: Canonical stream contracts; ensure this module is registered by `src/lib.rs` before importing `crate::streams`.
- `src/transport/connection.rs`: Connection state machine and driver lifecycle.
- `src/transport/socket.rs`: Client socket implementations and raw-frame refinement.
- `src/transport/server.rs`: Server accept loop and per-connection transport.
- `src/relay/protocol.rs`: NIP-01 messages, codecs, capabilities, and client operations.
- `src/relay/server.rs`: Server-side codec, admission, handlers, and session orchestration.
- `src/store/mod.rs`: Public storage capabilities and ingestion helper.
- `src/models/timeline.rs`: Representative snapshot-plus-change projection.

**Concrete Adapters:**
- `src/relay/backends/jsonl.rs`: File-backed relay socket/driver.
- `src/relay/backends/nak.rs`: Process-backed relay socket/driver.
- `src/store/backend.rs`: Adapts memory implementations to `EventStoreBackend`.
- `src/store/adapter.rs`: Adapts complete synchronous stores to async callers.

**Testing:**
- `src/event.rs`: Co-located domain unit tests.
- `src/transport/connection.rs`: Co-located connection state-machine tests.
- `src/transport/server.rs`: Co-located server transport tests.
- `src/relay/protocol.rs`: Co-located protocol and operation tests.
- `src/relay/server.rs`: Co-located server/session tests.
- `src/relay/backends/jsonl.rs`: Co-located filesystem backend tests.
- `src/store/sync.rs`, `src/store/adapter.rs`: Co-located store wrapper tests.
- `src/models/tests.rs`: Shared model integration-style tests declared by `src/models/mod.rs`.

## Naming Conventions

**Files:**
- Use lowercase `snake_case.rs` for modules: `routed_event_memory.rs`, `relay_common.rs`, `backpressure_demo.rs`.
- Use `mod.rs` only as a directory facade that declares children and re-exports the public surface: `src/relay/mod.rs`, `src/store/mod.rs`, `src/models/mod.rs`.
- Name a file after its primary responsibility rather than its principal type when the module hosts a family of types: `src/transport/connection.rs`, `src/relay/protocol.rs`, `src/store/change.rs`.
- Co-locate unit tests in a `mod tests` block; use a separate `tests.rs` only when tests span sibling model modules (`src/models/tests.rs`).
- Name runnable demonstrations by behavior/backend using `*_demo.rs`, `relay_*.rs`, or `serve_*.rs` (`src/demos/`).

**Directories:**
- Use lowercase plural domain/layer names: `src/streams`, `src/models`, `src/relay/backends`.
- Nest a directory when it has a clear internal facade and multiple cohesive implementations; expose it through its local `mod.rs` (`src/relay/backends/`).

**Rust Items:**
- Use `PascalCase` for types and traits: `ManagedSocket`, `TypedRelaySocket`, `AsyncEventStoreWrite` (`src/transport/connection.rs`, `src/relay/protocol.rs`, `src/store/mod.rs`).
- Use `snake_case` for functions and methods: `managed_socket`, `serve_relay`, `matching_events` (`src/transport/connection.rs`, `src/relay/server.rs`, `src/models/filters.rs`).
- Suffix lifecycle futures with `Driver`, handles with `Socket`/`Store`, event unions with `Event`, configuration values with `Config`, and errors with `Error` (`src/transport/`, `src/relay/backends/`, `src/store/adapter.rs`).
- Name constructor pairs after the concrete resource and return `(Handle, Driver)`: `websocket_socket`, `unix_socket`, `nak_socket`, `jsonl_socket` (`src/transport/socket.rs`, `src/relay/backends/`).

## Where to Add New Code

**New Transport:**
- Contract changes: `src/streams/` only when every transport needs the new primitive.
- Client implementation: add a focused module under `src/transport/` and export it from `src/transport/mod.rs`.
- Raw relay integration: implement `Socket` and `RawRelaySocket` following `src/transport/socket.rs`.
- Tests: co-locate state-machine and adapter tests in the new module's `#[cfg(test)] mod tests`.

**New Relay Backend:**
- Primary code: `src/relay/backends/<backend_name>.rs`.
- Registration: declare/re-export it from `src/relay/backends/mod.rs`; the parent facade in `src/relay/mod.rs` re-exports backends.
- Contracts: implement `Socket` and `TypedRelaySocket`, return an explicit driver, and report truthful `RelayCapabilities` following `src/relay/backends/nak.rs` and `src/relay/backends/jsonl.rs`.
- Tests: co-locate backend tests in `src/relay/backends/<backend_name>.rs`.

**New Protocol Layer or Operation:**
- Message types/codec/client operation: `src/relay/protocol.rs`; split into a new `src/relay/<feature>.rs` if it forms a separate NIP or cohesive layer, then register it in `src/relay/mod.rs`.
- Server behavior: `src/relay/server.rs` or a new focused sibling registered by `src/relay/mod.rs`.
- Preserve lower-layer values through the `ParentSignal` pattern in `src/streams/transform.rs`.
- Tests: co-locate protocol tests with the affected module.

**New Storage Backend:**
- Storage engine: add an implementation under `src/memory/` when it is in-memory, or create a focused `src/<storage_name>/` module for a different persistence family.
- Common port: implement `EventStoreBackend` in `src/store/backend.rs` or beside the new type when orphan rules and cohesion favor local implementation.
- Observable wrapper: reuse `SyncStore` from `src/store/sync.rs`; use `AsyncStore` from `src/store/adapter.rs` for synchronous engines.
- Tests: co-locate backend invariants with the implementation and observable behavior with the adapter/wrapper.

**New Functional Model:**
- Implementation: `src/models/<model_name>.rs`.
- Registration: declare and re-export it from `src/models/mod.rs`; add shared cross-model cases to `src/models/tests.rs`.
- Pattern: subscribe before snapshot, deduplicate overlap, propagate lag, and return `ModelResult` following `src/models/timeline.rs`.

**New Demo/Executable Flow:**
- Implementation: `src/demos/<behavior>.rs`.
- Registration: declare it in `src/demos/mod.rs` and add a match arm plus usage text in `src/main.rs`.
- Shared output/consumption helpers: `src/demos/relay_common.rs`.

**Utilities:**
- Shared domain helper: keep it beside its domain type in `src/event.rs` or the owning layer.
- Cross-cutting stream primitive: `src/streams/` with one responsibility per file and re-export through `src/streams/mod.rs`.
- Avoid a generic `utils.rs`; place helpers in the narrowest module that owns their invariants.

## Special Directories

**`.planning/codebase/`:**
- Purpose: Store generated current-state codebase maps consumed by GSD planning and execution.
- Generated: Yes.
- Committed: Determined by the orchestrator/repository workflow; mapper agents do not commit.

**`data/`:**
- Purpose: Store the local JSONL event corpus used by file-backed examples.
- Generated: Runtime-appended data is possible through `src/relay/backends/jsonl.rs`.
- Committed: `data/events.jsonl` is present in the workspace; treat modifications as application data, not source edits.

**`src/streams/`:**
- Purpose: Hold the canonical low-level contracts being consumed by the transport refactor.
- Generated: No.
- Committed: The directory is currently untracked, and `src/lib.rs` does not declare it; register and version the complete module as one architectural unit before relying on `crate::streams`.

**`target/`:**
- Purpose: Cargo compilation artifacts when present.
- Generated: Yes.
- Committed: No; never place source or planning artifacts here.

---

*Structure analysis: 2026-08-29*
