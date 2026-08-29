# Technology Stack

**Analysis Date:** 2026-08-29

## Languages

**Primary:**
- Rust 2024 edition - All library, binary, demo, test, and benchmark code in `src/`, `src/main.rs`, `src/lib.rs`, and `benches/event_memory.rs`; the edition is declared in `Cargo.toml`.

**Secondary:**
- Markdown - Project usage and architecture guidance in `README.md`.
- TOML - Package and formatting configuration in `Cargo.toml` and `rustfmt.toml`; resolved dependency state in `Cargo.lock`.
- JSON/NDJSON at runtime - NIP-01 wire messages and append-only event records are encoded through `serde_json` in `src/relay/protocol.rs` and `src/relay/backends/jsonl.rs`.

## Runtime

**Environment:**
- Native Rust executable/library on Tokio's asynchronous runtime; `#[tokio::main]` initializes the demo binary in `src/main.rs`.
- Development toolchain detected: `rustc 1.95.0` and `cargo 1.95.0`. The repository does not pin a toolchain with `rust-toolchain.toml`, so use a compiler supporting Rust edition 2024.
- Unix-domain socket support in `src/transport/socket.rs` and `src/demos/relay_unix.rs` makes the complete feature set Unix-oriented; WebSocket, JSONL, and in-memory layers are otherwise portable where their dependencies compile.

**Package Manager:**
- Cargo 1.95.0 detected; package manifest is `Cargo.toml`.
- Lockfile: present and committed as `Cargo.lock` (lock format 4).

## Frameworks

**Core:**
- Tokio 1.53.1 - Async runtime, task spawning, networking, filesystem access, subprocesses, timers, signals, and bounded channels throughout `src/`.
- futures-util 0.3.34, tokio-stream 0.1.19, and async-stream 0.3.6 - `Stream`/`Sink` composition, Tokio channel wrappers, and generated asynchronous streams in `src/transport/`, `src/relay/`, `src/store/`, and `src/models/`.
- tokio-tungstenite 0.30.0 - WebSocket clients and servers in `src/transport/connection.rs` and `src/transport/server.rs`; outbound TLS uses rustls with WebPKI roots through the features in `Cargo.toml`.

**Testing:**
- Rust built-in test harness - Unit tests are embedded in source modules under `src/`; async tests use `#[tokio::test]`.
- Tokio 1.53.1 `test-util` - Paused-clock and time-advance tests in `src/transport/connection.rs`.
- Criterion 0.7.0 - Non-harness microbenchmarks in `benches/event_memory.rs`, registered by `[[bench]]` in `Cargo.toml`.

**Build/Dev:**
- Cargo - Build, test, documentation, lint, run, and benchmark orchestration; commands are documented in `README.md`.
- rustfmt - Formatting configured by `rustfmt.toml` with two-space indentation and otherwise default settings.
- Clippy - Linting is expected via `cargo clippy --all-targets` as documented in `README.md`; no repository-specific Clippy configuration is present.

## Key Dependencies

**Critical:**
- tokio 1.53.1 - Execution and I/O foundation; `full` features are enabled in `Cargo.toml`.
- tokio-tungstenite 0.30.0 - Nostr relay WebSocket connectivity and accepted server connections; client-side TLS uses `rustls-tls-webpki-roots` rather than native TLS.
- serde 1.0.229 and serde_json 1.0.151 - Typed Nostr events, filters, and NIP-01 protocol serialization in `src/event.rs` and `src/relay/protocol.rs`; JSONL persistence in `src/relay/backends/jsonl.rs`.
- futures-util 0.3.34 - Generic asynchronous stream/sink abstractions used as the public composition model across `src/lib.rs`.
- tokio-util 0.7.19 - `LinesCodec` framing for newline-delimited Unix socket transport in `src/transport/socket.rs`.

**Infrastructure:**
- slotmap 1.1.1 - Stable keys for indexed in-memory events in `src/memory/event_memory.rs`.
- lru 0.16.4 - Bounded deduplication/state tracking used by stream and model implementations under `src/`.
- smallvec 1.15.2 - Small inline collections used to reduce allocation in in-memory routing/query paths under `src/memory/`.
- `nak` executable (external, unversioned) - Optional process-backed Nostr client required by `src/relay/backends/nak.rs`, `src/relay/legacy_nak.rs`, and the `relay-nak`, `timeline-nak`, and `serve-nak` demos.

## Configuration

**Environment:**
- No `.env` files or environment-variable reads are present. Runtime options are command-line positional values plus `--publish` and `--bind`, parsed manually in `src/main.rs`.
- WebSocket clients accept a relay URL argument and default to `wss://nos.lol` in `src/demos/relay_websocket.rs`, `src/demos/relay_nak.rs`, `src/demos/timeline_nak.rs`, and `src/demos/serve_nak.rs`.
- Relay servers accept `--bind` and default to `[::]:7777` in `src/main.rs`; this exposes the cleartext WebSocket listener on all IPv6 interfaces unless overridden.
- JSONL demos accept a filesystem path; temporary process-specific files are used when no path is supplied in `src/demos/relay_jsonl.rs` and `src/demos/serve_jsonl.rs`.
- Library-level tuning is expressed with Rust config structs such as `ConnectionConfig` in `src/transport/connection.rs`, `WebSocketServerConfig` in `src/transport/server.rs`, `NakConfig` in `src/relay/backends/nak.rs`, and `JsonlConfig` in `src/relay/backends/jsonl.rs`.

**Build:**
- `Cargo.toml` defines crate metadata, direct dependencies, development dependencies, and the Criterion benchmark target.
- `Cargo.lock` pins the complete dependency graph for reproducible application builds.
- `rustfmt.toml` sets `tab_spaces = 2`.
- No feature flags, build script, workspace members, container configuration, release profile overrides, or CI build definition are detected.

## Platform Requirements

**Development:**
- Rust/Cargo toolchain supporting edition 2024; the detected working toolchain is Rust 1.95.0.
- Network access is needed only for live WebSocket relay demos and dependency retrieval; local unit tests and the Unix/JSONL demos do not require an external service.
- Install `nak` on `PATH`, or provide a custom `NakConfig::program` from library code, for the process-backed integrations in `src/relay/backends/nak.rs`.
- A Unix-like OS is required to compile/run `tokio::net::UnixStream` and `UnixListener` usages in `src/transport/socket.rs` and `src/demos/relay_unix.rs` without conditional compilation.

**Production:**
- No production deployment target or packaging is defined. The crate builds a native `nostr-streams` binary from `src/main.rs` and a reusable library from `src/lib.rs`.
- The server demos in `src/demos/serve_jsonl.rs` and `src/demos/serve_nak.rs` provide plain `ws://` listeners only. Production operation requires an external TLS terminator and additional policy/security layers noted in `README.md`.

---

*Stack analysis: 2026-08-29*
