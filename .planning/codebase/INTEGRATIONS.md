# External Integrations

**Analysis Date:** 2026-08-29

## APIs & External Services

**Nostr Relay Protocol:**
- Remote Nostr relays - Read subscriptions and optional event publication over NIP-01 WebSocket messages.
  - SDK/Client: Custom typed client in `src/relay/protocol.rs` over `tokio-tungstenite` transport in `src/transport/connection.rs` and `src/transport/socket.rs`.
  - Auth: None. NIP-42 authentication is explicitly outside the implemented layers in `README.md`; no credential or environment variable is consumed.
  - Endpoint: Caller-supplied `ws://` or `wss://` URL; demos default to `wss://nos.lol` in `src/demos/relay_websocket.rs`, `src/demos/relay_nak.rs`, `src/demos/timeline_nak.rs`, and `src/demos/serve_nak.rs`.
  - TLS: Outbound `wss://` connections use rustls and WebPKI roots configured by `tokio-tungstenite` features in `Cargo.toml`.
- Local NIP-01-compatible relay server - Accepts downstream clients over plain WebSocket.
  - SDK/Server: Custom server transport in `src/transport/server.rs` and NIP-01 serving layer in `src/relay/server.rs`.
  - Auth: None; `AllowAll` admits every structurally decoded request/event in `src/relay/server.rs`, and both server demos select it in `src/demos/serve_jsonl.rs` and `src/demos/serve_nak.rs`.
  - Bind: `[::]:7777` by default, overridden with `--bind` in `src/main.rs`.

**External Command-Line Service:**
- `nak` Nostr CLI - Alternative typed relay backend that runs `nak req` and `nak event` child processes for remote relay access.
  - SDK/Client: `tokio::process::Command` integration in `src/relay/backends/nak.rs`; legacy event-only adapter in `src/relay/legacy_nak.rs`.
  - Auth: None configured by this repository.
  - Discovery: Program name defaults to `nak` on `PATH` via `NakConfig` in `src/relay/backends/nak.rs`; library callers may supply an explicit executable path.
  - Data exchange: Filters and events are serialized as JSON; stdout/stderr and exit status become typed process lifecycle events in `src/relay/backends/nak.rs`.

## Data Storage

**Databases:**
- No external database provider or database client is implemented.
- Observable storage contracts support future native async database implementations through `AsyncEventStore` in `src/store/adapter.rs` and related traits under `src/store/`, but current concrete stores are local memory and JSONL.

**File Storage:**
- Local append-only JSONL files - One bare Nostr event object per line, implemented by `jsonl_socket` in `src/relay/backends/jsonl.rs`.
  - Connection: Caller-supplied filesystem path; no environment variable.
  - Client: Tokio async filesystem APIs and `serde_json` in `src/relay/backends/jsonl.rs`.
  - Behavior: Finite requests scan existing records; live requests poll for appended lines; publication appends serialized events.
- Local temporary files - Demo-default JSONL paths are derived from `std::env::temp_dir()` and the process ID in `src/demos/relay_jsonl.rs` and `src/demos/serve_jsonl.rs`.

**Caching:**
- Process-local only. `EventMemory` and `RoutedEventMemory` provide bounded indexed event storage in `src/memory/event_memory.rs` and `src/memory/routed_event_memory.rs`; `lru` and `smallvec` support bounded/deduplicated stream state under `src/`.
- No Redis, Memcached, or other remote cache is detected.

## Authentication & Identity

**Auth Provider:**
- Not implemented. No OAuth, session, API-key, or identity-provider dependency is present.
  - Implementation: NIP-01 event objects carry public keys and signatures as data in `src/event.rs`, but this crate does not implement NIP-42 connection authentication or cryptographic signature validation; `README.md` identifies both as future composable layers.
  - Server admission: `RelayAdmission` is the extension point in `src/relay/server.rs`; current demos use the permissive `AllowAll` implementation.

## Monitoring & Observability

**Error Tracking:**
- None. No hosted error-reporting SDK is present in `Cargo.toml`.

**Logs:**
- Direct `println!`/`eprintln!` console output in `src/main.rs`, `src/demos/`, and `src/relay/legacy_nak.rs`.
- Library operations primarily expose connection, lag, decode, process, and backend failures as typed stream values/errors in `src/transport/connection.rs`, `src/transport/server.rs`, `src/relay/protocol.rs`, and `src/relay/backends/`.
- No `tracing`, metrics, OpenTelemetry, or structured logging integration is detected.

## CI/CD & Deployment

**Hosting:**
- Not detected. No container, cloud platform, system service, or infrastructure manifest exists in the repository.

**CI Pipeline:**
- None detected; no `.github/workflows/` or alternate CI configuration is present.
- The documented local quality commands are `cargo test --workspace`, `cargo clippy --all-targets`, and `cargo doc --open` in `README.md`.

## Environment Configuration

**Required env vars:**
- None. `src/main.rs` reads process arguments, and no `std::env::var` calls are present.

**Secrets location:**
- Not applicable. No environment files or repository secret configuration are detected, and current integrations do not accept credentials.
- Do not add relay credentials to command output or JSONL records; introduce an explicit secret-management boundary when authentication is implemented.

## Webhooks & Callbacks

**Incoming:**
- No HTTP webhook endpoints.
- Plain WebSocket NIP-01 sessions are accepted by `websocket_server` in `src/transport/server.rs` and handled by `serve_relay` in `src/relay/server.rs`; these are persistent protocol connections, not webhook callbacks.

**Outgoing:**
- No HTTP webhooks.
- Persistent outbound WebSocket connections to caller-selected Nostr relays are established in `src/transport/connection.rs`.
- `nak` child processes initiate their own relay connections when selected through `src/relay/backends/nak.rs`.

## Local IPC

**Unix-Domain Sockets:**
- Newline-delimited JSON frames over `tokio::net::UnixStream` and `LinesCodec` are implemented by `unix_socket` in `src/transport/socket.rs`.
- The self-contained example creates and removes a temporary local socket and runs an in-process NIP-01 peer in `src/demos/relay_unix.rs`.
- No authentication or encryption is added at this layer; access control depends on filesystem/socket permissions and the surrounding process environment.

## Integration Constraints

**Protocol and Security Boundaries:**
- Downstream relay servers in `src/transport/server.rs` accept cleartext WebSockets; TLS termination is not implemented.
- `AllowAll` in `src/relay/server.rs` performs no rate limiting, authentication, or signature validation. `README.md` explicitly leaves TLS termination, NIP-11 metadata, NIP-42 authentication, rate limiting, and cryptographic validation to later layers.
- The `nak` backend reports limited capabilities in `src/relay/backends/nak.rs`: it does not provide genuine EOSE, CLOSED reasons, publication acknowledgements, connection epochs, or multiple-filter operations. `src/relay/server.rs` provides explicit adaptation policies for serving it.
- JSONL persistence in `src/relay/backends/jsonl.rs` is a local append-only event store, not a transactional database; coordinate deployment expectations around filesystem durability and concurrent writers.

---

*Integration audit: 2026-08-29*
