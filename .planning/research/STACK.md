# Technology Stack

**Project:** Rustic Applesauce (`nostr-streams` v0.1)
**Researched:** 2026-08-29
**Confidence:** MEDIUM (primary docs and published manifests cross-checked against the prototype lockfile)

## Recommendation

Keep the Tokio/futures/tokio-tungstenite axis. It is the idiomatic stack for a reusable, stream-first Tokio library and the prototype is already on the current compatible line. The v0.1 change is dependency and feature contraction around the client relay pool, not a framework migration.

Declare Rust 1.85 as the MSRV. It is the first compiler for edition 2024 and the declared MSRV of `tokio-tungstenite` 0.30. Test that floor in CI as well as stable.

## Recommended Stack

### Core Async and Stream Layer

| Technology | Version | Purpose | Why |
|------------|---------|---------|-----|
| Rust | edition 2024; `rust-version = "1.85"` | Language and compatibility contract | Matches the selected edition and the highest dependency MSRV. |
| Tokio | `1.53` | Runtime integration, TCP, timers, bounded channels, `Notify` | Supplies explicit driver ownership, demand leases, idle timers, reconnect loops, and bounded fan-out. Use granular features, not `full`. |
| `futures-util` | `0.3.34` | Public `Stream`/`Sink` vocabulary and combinators | Ecosystem-standard interface implemented by WebSocket streams. Keep `default-features = false`, features `std` and `sink`. |
| `tokio-stream` | `0.1.19` | Adapt Tokio receivers to `Stream` | `BroadcastStream`, `WatchStream`, and `ReceiverStream` fit hot-event/latest-state contracts. Disable default `time`; enable only `sync`. |
| `async-stream` | `0.3.6` | Implement operation streams | Retain for readable request, publish, merge, and cancellation-aware state machines. Do not expose generated concrete types. |

### WebSocket and Protocol Layer

| Technology | Version | Purpose | Why |
|------------|---------|---------|-----|
| `tokio-tungstenite` | `0.30.0` | Tokio WebSocket client and text-frame transport | Current line; `WebSocketStream` implements `Stream` and `Sink`. Use `default-features = false` with `connect` and one rustls root strategy. |
| rustls WebPKI roots | `rustls-tls-webpki-roots` feature | Portable `wss://` TLS | Avoids OpenSSL/native-tls deployment variance. Document that private/system CAs need a custom connector or future opt-in native-roots feature. |
| `url` | `2.5.8` | Parse, validate, and canonicalize relay pool keys | Reuse depends on one identity for equivalent URLs. Use a `RelayUrl` newtype and allow only `ws`/`wss`; never normalize by string manipulation. |
| `serde` | `1.0.229`, `derive` | Typed NIP-01 values | Stable ecosystem standard already used by validated event/filter types. |
| `serde_json` | `1.0.151` | NIP-01 JSON frames | Parse complete WebSocket text frames; line framing is unnecessary. |

### Development and Release Tooling

| Technology | Version | Purpose | Why |
|------------|---------|---------|-----|
| Tokio dev dependency | `1.53`, features `macros`, `rt-multi-thread`, `sync`, `time`, `test-util` | Async and paused-clock tests | Makes keep-alive, reconnect, cancellation, and demand-drop behavior deterministic. |
| Cargo built-ins | stable plus Rust 1.85 CI | Quality and packaging | Gate fmt, Clippy with warnings denied, tests, docs, and `cargo package`. |
| Criterion | remove unless a relay benchmark survives | Benchmarking | The current benchmark targets deferred event-memory code. Reintroduce only with a relay-pool performance budget. |

## Prescriptive Manifest Shape

```toml
[package]
name = "nostr-streams"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"
license = "MIT"
# Add repository, documentation, readme, keywords, and categories.

[dependencies]
async-stream = "0.3.6"
futures-util = { version = "0.3.34", default-features = false, features = ["std", "sink"] }
serde = { version = "1.0.229", features = ["derive"] }
serde_json = "1.0.151"
tokio = { version = "1.53", features = ["macros", "net", "rt", "sync", "time"] }
tokio-stream = { version = "0.1.19", default-features = false, features = ["sync"] }
tokio-tungstenite = { version = "0.30.0", default-features = false, features = ["connect", "rustls-tls-webpki-roots"] }
url = "2.5.8"

[dev-dependencies]
tokio = { version = "1.53", features = ["macros", "rt-multi-thread", "sync", "time", "test-util"] }
```

Use compatible requirements rather than exact `=` pins. The repository lockfile makes CI reproducible but does not constrain downstream library consumers.

## Compatibility and MSRV

| Item | Declared MSRV | Implication |
|------|---------------|-------------|
| Rust 2024 edition | Rust 1.85 | Minimum possible project compiler. |
| `tokio-tungstenite` 0.30.0 | Rust 1.85 | Confirms the effective floor. |
| Tokio 1.53.1 | Rust 1.71 | Below project floor. |
| `futures-util` 0.3.34 | Rust 1.71 | Below project floor. |
| `tokio-stream` 0.1.19 | Rust 1.71 | Below project floor. |
| `serde` 1.0.229 | Rust 1.56 | Below project floor. |
| `serde_json` 1.0.151 | Rust 1.71 | Below project floor. |
| `url` 2.5.8 | Rust 1.63 | Below project floor; its IDNA backend still affects compile size/time. |

Edition 2024 implies Cargo resolver 3 and rust-version-aware fallback. This is not a substitute for `cargo +1.85 check --all-features`. Treat a future MSRV increase as a documented compatibility-policy change.

## Public API Guidance

- Expose ecosystem `Stream` APIs, not a project-specific observable abstraction. Prefer `impl Stream<Item = ...> + Send + 'static`; box only for stable named/heterogeneous return types and document the allocation.
- Keep the explicit handle/driver pair. Cloneable handles must not hide I/O ownership or shutdown.
- Use bounded `mpsc` for commands, `broadcast` for hot fan-out with explicit lag, `watch` for current state, and `oneshot` for acknowledgements. Never use unbounded channels to evade backpressure design.
- Do not add `tokio-util::CancellationToken` by default. The demand lease plus driver shutdown/`Notify` design is sufficient if race-tested. Add it only if structured child-task cancellation becomes real complexity.
- Keep operation and subscription IDs strongly typed. Make multi-relay deduplication small, bounded, and scoped to a group/request stream.
- Surface typed lifecycle/errors; do not install a logger or tracing subscriber in a library. Optional `tracing` instrumentation can be added later without becoming correctness machinery.

## Alternatives Considered

| Category | Recommended | Alternative | Why Not |
|----------|-------------|-------------|---------|
| Runtime | Tokio | async-std, smol, runtime-neutral traits | Existing validated transport is Tokio-specific and Tokio provides the exact channel/time/test primitives. Abstraction adds cost without an active portability requirement. |
| WebSocket | `tokio-tungstenite` | `fastwebsockets`, framework sockets | Direct `Stream`/`Sink`, client/TLS support, and validated behavior. Server frameworks pull deferred concerns; no evidence justifies a performance switch. |
| TLS roots | rustls WebPKI | native-tls/native roots | Portable and deterministic. Native roots should be an explicit choice for enterprise/private CAs. |
| Nostr types | Existing focused `Event`, `Filter`, NIP-01 messages | mandatory `nostr` 0.44.6 / `nostr-sdk` | rust-nostr docs label the API alpha; its crypto/many-NIP surface exceeds v0.1. Consider optional interoperability after contracts stabilize. |
| Errors | Typed public enums | `anyhow` public errors | `anyhow` erases programmatic structure. `thiserror` is acceptable if it removes meaningful boilerplate, but is not architecturally necessary. |
| Stream implementation | `async-stream` plus combinators | manual `poll_next` everywhere | Manual polling raises pinning/cancellation risk. Reserve it for measured hot paths or semantics combinators cannot express. |
| Relay URL identity | `url::Url` newtype | raw `String` | Strings permit duplicate connections and inconsistent scheme/default-port/fragment policy. |

## Remove or Do Not Add for v0.1

- Remove `tokio-util`/`codec` after Unix/line transport deletion; Nostr WebSockets use complete frames, not `LinesCodec`.
- Remove `slotmap`, `lru`, and `smallvec` if only deferred store/model code uses them.
- Remove Criterion and the event-memory bench when that code leaves scope.
- Do not enable Tokio `full`; it brings filesystem, process, signal, multi-thread runtime, and unrelated APIs.
- Do not enable multiple TLS backends/root sources by default.
- Do not add a WebSocket server framework, database, persistence, Unix sockets, JSONL, child processes, or CLI parser to the v0.1 library.
- Do not depend on `nostr-sdk` or `nostr-relay-pool`; this crate implements distinct stream-first lifecycle semantics rather than wrapping another pool.
- Do not expose `tokio_tungstenite::Message` at the high-level relay API; keep transport versions behind the protocol boundary.

## Sources

- [Tokio 1.53.1](https://docs.rs/crate/tokio/1.53.1) and [feature guidance](https://docs.rs/tokio/latest/tokio/#feature-flags)
- [`tokio-tungstenite` 0.30.0](https://docs.rs/tokio-tungstenite/0.30.0/tokio_tungstenite/) and [features](https://docs.rs/crate/tokio-tungstenite/0.30.0/features)
- [`futures-util` 0.3.34](https://docs.rs/futures-util/0.3.34/futures_util/)
- [`tokio-stream` 0.1.19 manifest](https://docs.rs/crate/tokio-stream/0.1.19/source/Cargo.toml)
- [Serde 1.0.229](https://docs.rs/serde/1.0.229/serde/) and [`serde_json` 1.0.151](https://docs.rs/serde_json/1.0.151/serde_json/)
- [`url` 2.5.8 manifest](https://docs.rs/crate/url/2.5.8/source/Cargo.toml)
- [Cargo `rust-version`](https://doc.rust-lang.org/stable/cargo/reference/rust-version.html) and [Rust 2024 resolver](https://doc.rust-lang.org/stable/edition-guide/rust-2024/cargo-resolver.html)
- [`nostr` 0.44.6](https://docs.rs/nostr/0.44.6/nostr/) (types and upstream alpha-state notice)

## Confidence Notes

Core version, feature, and MSRV claims are MEDIUM confidence under the configured seam and were checked against primary docs plus local crates.io-published manifests. Not adopting rust-nostr mandatorily is an architectural judgment, not a claim its types are unsuitable. Recheck the minimal Tokio features after deferred modules are deleted; the compiler is the authoritative feature audit.
