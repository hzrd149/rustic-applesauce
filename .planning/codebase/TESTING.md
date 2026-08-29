# Testing Patterns

**Analysis Date:** 2026-08-29

## Test Framework

**Runner:**
- Rust built-in test harness via Cargo (Rust 2024 edition), configured by `Cargo.toml`.
- Async tests use `#[tokio::test]`; Tokio `1` enables `test-util` under `[dev-dependencies]` in `Cargo.toml`.
- Benchmarks use Criterion `0.7`; the `event_memory` benchmark disables the default harness in `Cargo.toml` and is implemented in `benches/event_memory.rs`.
- Config: `Cargo.toml` (no separate test-runner configuration file).

**Assertion Library:**
- Rust standard `assert!`, `assert_eq!`, `assert_ne!`, `matches!`, and explicit `panic!`; no third-party assertion crate is configured.

**Run Commands:**
```bash
cargo test --workspace      # Run unit and documentation tests
cargo test <test_name>      # Run one named test while iterating
cargo test -- --nocapture   # Run tests and show captured output
cargo bench                 # Run Criterion benchmarks from benches/event_memory.rs
cargo clippy --all-targets  # Compile/lint library, binary, tests, and benchmarks
```

`README.md` documents `cargo test --workspace` and `cargo clippy --all-targets`. There is no watch-mode tool or script configured; use an external watcher only as a local convenience. As of the analysis date, `cargo test --workspace` does not compile: `src/lib.rs` does not declare `src/streams/mod.rs`, and imports through `crate::layered` in `src/relay/protocol.rs`, `src/relay/server.rs`, `src/relay/backends/jsonl.rs`, and `src/relay/backends/nak.rs` cannot resolve the stream abstractions.

## Test File Organization

**Location:**
- Co-locate unit and module-level integration tests at the bottom of implementation files inside `#[cfg(test)] mod tests`, as in `src/event.rs`, `src/memory/event_memory.rs`, `src/transport/connection.rs`, and `src/relay/protocol.rs`.
- Use a sibling private test module when the suite spans several implementation files: `src/models/mod.rs` declares `#[cfg(test)] mod tests;`, implemented by `src/models/tests.rs`.
- No top-level `tests/` E2E/integration-test directory exists. Cross-component scenarios currently remain crate-internal tests in `src/relay/protocol.rs`, `src/relay/server.rs`, `src/relay/backends/jsonl.rs`, and `src/models/tests.rs`.
- Performance tests live separately in `benches/event_memory.rs`.

**Naming:**
- Name test functions in `snake_case` as behavior statements: `filter_rejects_when_one_constraint_fails` (`src/event.rs`), `reports_lag_only_to_the_slow_subscriber` (`src/transport/connection.rs`), and `malformed_line_is_a_parent_value_and_scanning_continues` (`src/relay/backends/jsonl.rs`).
- Name fixture functions after the domain value they create (`event`, `note`, `store`, `config`, `path`) in `src/event.rs`, `src/models/tests.rs`, `src/transport/connection.rs`, and `src/relay/backends/jsonl.rs`.

**Structure:**
```text
src/<module>.rs
└── #[cfg(test)] mod tests { ... }       # default

src/models/mod.rs
└── #[cfg(test)] mod tests;
src/models/tests.rs                      # larger subsystem suite

benches/event_memory.rs                  # Criterion performance suite
```

## Test Structure

**Suite Organization:**
```rust
#[cfg(test)]
mod tests {
  use super::*;

  fn event(id: &str) -> Event {
    Event {
      id: id.into(),
      // deterministic fields omitted
    }
  }

  #[tokio::test]
  async fn operation_exposes_expected_behavior() {
    let (system, driver) = build_system();
    let driver = tokio::spawn(driver);

    let result = system.operation(event("one")).await.unwrap();
    assert!(matches!(result, ExpectedVariant { .. }));

    system.shutdown();
    driver.await.unwrap().unwrap();
  }
}
```
This setup/act/assert/explicit-shutdown pattern is used in `src/store/adapter.rs`, `src/relay/protocol.rs`, `src/relay/backends/jsonl.rs`, and `src/transport/connection.rs`.

**Patterns:**
- Build deterministic data with small local helper functions and struct literals using `..Default::default()`, as in `src/event.rs`, `src/models/tests.rs`, and `src/memory/event_memory.rs`.
- Exercise public behavior rather than private fields where possible; stream tests poll emitted values with `StreamExt::next` and validate enum shapes using `matches!`, as in `src/models/tests.rs` and `src/relay/protocol.rs`.
- Spawn explicit driver futures, perform the scenario, request shutdown, and await both driver and fake-server tasks to prevent leaked tasks, following `src/relay/protocol.rs` and `src/transport/connection.rs`.
- Use loopback TCP on `127.0.0.1:0` for real WebSocket protocol boundaries in `src/relay/protocol.rs`; use Unix sockets for newline-framed transport tests in the same file.
- Use assertion messages for semantics that otherwise look surprising, such as snapshot deduplication in `src/relay/server.rs`.
- Tests use `unwrap`/`expect` aggressively for setup and success-path operations so unexpected failures stop at the exact step. Use descriptive `expect` or `panic!` when the expected shape is important, as in `src/relay/protocol.rs`.
- Cleanup filesystem fixtures explicitly with `std::fs::remove_file` after driver shutdown, as in `src/relay/backends/jsonl.rs`.

## Mocking

**Framework:** Hand-written fakes and local servers; no mocking crate is configured.

**Patterns:**
```rust
struct FakeConnector {
  attempts: AtomicUsize,
  transports: Mutex<VecDeque<Result<BoxTransport, ConnectionError>>>,
}

impl TransportConnector for FakeConnector {
  fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    let result = self.transports.lock().unwrap().pop_front().unwrap();
    Box::pin(async move { result })
  }
}
```
The complete fake transport, peer, connector, and pending-connector pattern is in `src/transport/connection.rs`. It uses Tokio unbounded channels to script inbound/outbound frames and atomics to observe connection attempts and closure.

**What to Mock:**
- Mock trait-defined process/network boundaries when testing scheduling, reconnect, lag, demand, or state-machine behavior. Implement `TransportConnector`, `Stream`, and `Sink` locally as in `src/transport/connection.rs`.
- Wrap a real store with a narrow behavior fake when controlling an async boundary; `DelayedStore` in `src/models/tests.rs` gates `query` with `tokio::sync::Notify` to reproduce snapshot races deterministically.
- Use a real loopback listener or temporary Unix socket when codec framing and WebSocket interoperability are part of the behavior under test, as in `src/relay/protocol.rs` and `src/relay/server.rs`.

**What NOT to Mock:**
- Do not mock pure event/filter/memory logic; construct real `Event`, `Filter`, `EventMemory`, and `RoutedEventMemory` values as in `src/event.rs` and `src/memory/*.rs`.
- Do not mock in-memory store composition when testing models; compose `EventMemory`, `SyncStore`, and `AsyncStore` directly, as in `src/models/tests.rs`.
- Do not replace serde or the Tokio channel primitives with mocks when serialization, lag, ordering, or backpressure is the subject of the test; exercise the real implementation as in `src/relay/protocol.rs`, `src/store/sync.rs`, and `src/transport/connection.rs`.

## Fixtures and Factories

**Test Data:**
```rust
fn note(id: &str, created_at: u64) -> Arc<Event> {
  Arc::new(Event {
    id: id.into(),
    pubkey: "author".into(),
    created_at,
    kind: 1,
    tags: Vec::new(),
    content: String::new(),
    sig: String::new(),
  })
}
```
This is the established deterministic event-factory style from `src/models/tests.rs`; similar local factories appear in `src/event.rs`, `src/store/adapter.rs`, `src/memory/event_memory.rs`, and `src/relay/backends/jsonl.rs`.

**Location:**
- Keep narrowly scoped fixtures in the test module that consumes them; there is no shared fixtures directory.
- Generate temporary paths using `std::env::temp_dir()`, the process ID, and an atomic sequence value, as in `src/relay/backends/jsonl.rs`. Related process/script fixtures are in `src/relay/protocol.rs` and `src/relay/server.rs`.
- When adding filesystem tests, preserve the unique-path convention and remove files/sockets explicitly. No `tempfile` dependency or automatic RAII cleanup helper is configured.

## Coverage

**Requirements:** None enforced. `Cargo.toml` has no coverage dependency or threshold, and no CI workflow is present. The source currently contains 53 declared tests across 10 Rust files, but the suite cannot compile in the current crate-root/module state.

**View Coverage:**
```bash
# Not configured in this repository. A common local option, if installed, is:
cargo llvm-cov --workspace
```
Do not assume `cargo llvm-cov` is available until the project adds or documents it. If coverage becomes a gate, add the tool and threshold to project/CI configuration rather than relying on an undocumented local command.

## Test Types

**Unit Tests:**
- Pure matching, ordering, indexing, eviction, and routing behavior in `src/event.rs`, `src/memory/event_memory.rs`, and `src/memory/routed_event_memory.rs`.
- Adapter and synchronization behavior in `src/store/adapter.rs` and `src/store/sync.rs`.
- State-machine logic with hand-written fakes in `src/transport/connection.rs`.

**Integration Tests:**
- Crate-internal async component tests combine real codecs, sockets, stores, streams, and drivers in `src/relay/protocol.rs`, `src/relay/server.rs`, `src/relay/backends/jsonl.rs`, and `src/models/tests.rs`.
- Network boundary tests bind ephemeral loopback ports, while file-backed tests create unique files in the OS temp directory. They are still compiled as unit-test modules, not as Cargo external integration-test crates.

**E2E Tests:**
- Not used as an automated suite. `README.md` documents manual demo commands under `src/demos/` for Unix sockets, WebSockets, JSONL, and the external `nak` executable.
- Avoid requiring live public relays or `nak` in `cargo test`; use local servers, fake connectors, or temporary executable scripts as established in `src/relay/protocol.rs` and `src/relay/server.rs`.

## Common Patterns

**Async Testing:**
```rust
#[tokio::test(start_paused = true)]
async fn reconnect_waits_for_backoff() {
  let connector = FakeConnector::new(vec![Err(ConnectionError::Connect("offline".into()))]);
  let (socket, driver) = managed_socket_with_connector("wss://example.test", config(), connector);
  let task = tokio::spawn(driver);

  let _lease = socket.lease();
  tokio::time::advance(Duration::from_secs(1)).await;

  socket.shutdown();
  task.await.unwrap().unwrap();
}
```
- Use `#[tokio::test]` for ordinary async scenarios and `#[tokio::test(start_paused = true)]` plus Tokio test time for backoff/idle-timeout logic, following `src/transport/connection.rs`.
- Use `tokio::time::timeout` around operations that wait for external file/socket progress, as in `src/relay/backends/jsonl.rs`.
- Use `tokio::select!` and a `Notify` gate to prove a future has not completed too early, as in `src/models/tests.rs`.
- Pin returned streams with `futures_util::pin_mut!` before polling them, as in `src/models/tests.rs`.

**Error Testing:**
```rust
assert!(decode_client_message(r#"["REQ","",{}]"#).is_err());
assert!(matches!(
  model.next().await,
  Some(Err(ModelError::Changes(_)))
));
```
- Assert parse rejection with `.is_err()` when the error payload is not the contract, as in `src/relay/protocol.rs`.
- Assert exact enum category and relevant fields with `matches!` guards when error classification is the contract, as in `src/models/tests.rs`, `src/store/sync.rs`, and `src/transport/connection.rs`.
- Feed malformed input followed by valid input to verify recovery and continued scanning, as in `src/relay/backends/jsonl.rs`.

---

*Testing analysis: 2026-08-29*
