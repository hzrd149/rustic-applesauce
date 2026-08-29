# Coding Conventions

**Analysis Date:** 2026-08-29

## Naming Patterns

**Files:**
- Use lowercase `snake_case.rs` for modules and implementation files, such as `src/memory/event_memory.rs`, `src/transport/connection.rs`, and `src/relay/legacy_nak.rs`.
- Use `mod.rs` as the public boundary for multi-file subsystems, as in `src/memory/mod.rs`, `src/store/mod.rs`, `src/relay/mod.rs`, and `src/transport/mod.rs`.
- Keep tests inside the implementation file by default; use a sibling `tests.rs` only when a subsystem's test suite is large enough to separate, as `src/models/mod.rs` does with `src/models/tests.rs`.

**Functions:**
- Use `snake_case` names that describe behavior or construction: `compare_events_newest_first`, `candidate_wins`, `managed_socket_with_connector`, and `matching_events` in `src/event.rs`, `src/transport/connection.rs`, and `src/models/mod.rs`.
- Name constructors `new` and configuration variants `with_<property>`, as with `AsyncStore::new` and `AsyncStore::with_command_capacity` in `src/store/adapter.rs`.
- Name boolean queries with predicates such as `matches`, `contains`, `is_empty`, or `is_open`; examples are in `src/event.rs`, `src/memory/event_memory.rs`, and `src/transport/connection.rs`.
- In tests, name cases as complete behavior statements such as `completed_insert_is_visible_and_published` in `src/store/adapter.rs` and `timeline_reconciles_insert_buffered_during_async_snapshot` in `src/models/tests.rs`.

**Variables:**
- Use short conventional names only for tightly scoped domain values (`id`, `url`, `event`, `filter`); otherwise use intent-revealing `snake_case` such as `command_capacity`, `query_gate`, `change_capacity`, and `tail_poll_interval` in `src/store/adapter.rs`, `src/models/tests.rs`, and `src/relay/backends/jsonl.rs`.
- Prefix intentionally unused bindings with `_`, such as `_peer` and `_url` in test doubles in `src/transport/connection.rs`.
- Use uppercase `SCREAMING_SNAKE_CASE` for statics, such as `NEXT_PATH` in `src/relay/backends/jsonl.rs`.

**Types:**
- Use `UpperCamelCase` for structs, enums, traits, and type aliases: `Event`, `ModelError`, `AsyncEventStore`, `StoreInsertOutcome`, and `BoxTransport` in `src/event.rs`, `src/models/mod.rs`, `src/store/mod.rs`, and `src/transport/connection.rs`.
- Name error types with an `Error` suffix and event enums with an `Event` suffix, as in `AsyncStoreError`, `ConnectionError`, `ReqEvent`, and `JsonlFileEvent` in `src/store/adapter.rs`, `src/transport/connection.rs`, `src/relay/protocol.rs`, and `src/relay/backends/jsonl.rs`.
- Name test doubles with `Fake` or a behavior adjective (`FakeTransport`, `FakeConnector`, `PendingConnector`) as demonstrated in `src/transport/connection.rs`.

## Code Style

**Formatting:**
- Use `rustfmt` with the repository override `tab_spaces = 2` from `rustfmt.toml`; all blocks and continuation indentation should be two spaces.
- Run `cargo fmt --all` before handing off changes. The current `cargo fmt --all -- --check` reports an import wrapping difference in `src/transport/socket.rs`, so contributors should format that file rather than copying its current wrapping.
- Prefer trailing commas in multiline literals, calls, imports, and match arms, as shown throughout `src/models/tests.rs` and `src/transport/connection.rs`.
- Let rustfmt choose line wrapping; use method chains one operation per line when they exceed the configured width, as in `Filter::matches` in `src/event.rs`.

**Linting:**
- Use standard Rust compiler lints plus `cargo clippy --all-targets`, the command documented in `README.md`.
- No repository-specific `clippy.toml`, deny list, crate-level `#![deny(...)]`, or CI lint configuration is present. Do not introduce broad `#[allow(...)]` attributes without documenting the local reason.
- Keep code warning-free under `cargo clippy --all-targets`; compilation currently fails before linting because `src/lib.rs` does not expose `src/streams/mod.rs` and several modules import stream abstractions through the incompatible `crate::layered` alias.

## Import Organization

**Order:**
1. Import parent or sibling module items (`super::...`) when inside tests or tightly coupled submodules, as in `src/store/adapter.rs` and `src/models/tests.rs`.
2. Import crate-local items (`crate::...`), grouping related items in braces, as in `src/relay/protocol.rs` and `src/transport/socket.rs`.
3. Import external crates (`async_stream`, `futures_util`, `serde_json`, `tokio`), as in `src/relay/protocol.rs`.
4. Import the standard library (`std::...`), generally grouped by module, as in `src/relay/backends/nak.rs` and `src/transport/connection.rs`.
- Keep imports at module scope, and add test-only imports inside `#[cfg(test)] mod tests` so production builds do not acquire test dependencies, as in `src/event.rs` and `src/transport/connection.rs`.

**Path Aliases:**
- Use the crate root's compatibility re-exports (`crate::connection`, `crate::layered`, `crate::nip01`) only where the compatibility API is deliberate; these aliases are declared in `src/lib.rs`.
- Prefer canonical internal subsystem paths for new code (`crate::transport::connection`, `crate::transport::socket`, `crate::relay::protocol`, and `crate::streams`) to avoid confusing compatibility aliases with ownership. Ensure `src/lib.rs` declares any root module before importing it.
- The crate has no Cargo path alias mechanism; external consumers import the package as `nostr_streams`, as shown in `benches/event_memory.rs` and `src/demos/*.rs`.

## Error Handling

**Patterns:**
- Return typed `Result` values from fallible library operations. Define domain-specific enums such as `ModelError` in `src/models/mod.rs`, `AsyncStoreError` in `src/store/adapter.rs`, and `ConnectionError` in `src/transport/connection.rs`.
- Implement `fmt::Display` and `std::error::Error` manually for public error types, preserving the source category in enum variants; follow `AsyncStoreError` in `src/store/adapter.rs` and `ModelError` in `src/models/mod.rs`.
- Convert errors at abstraction boundaries with `map_err` and propagate with `?`, as in `AsyncStore::request`, `AsyncEventStore::get`, and `AsyncEventStoreWrite::insert` in `src/store/adapter.rs`.
- Represent recoverable stream failures as stream items rather than logging or panicking. `ModelError::Changes` in `src/models/mod.rs`, `StreamError` usage in `src/transport/connection.rs`, and parent/decode events in `src/relay/protocol.rs` establish this pattern.
- Use `assert!` for programmer-invalid configuration such as zero channel capacities in `src/store/adapter.rs`, `src/store/sync.rs`, `src/transport/connection.rs`, and `src/relay/backends/jsonl.rs`.
- Reserve `expect` for invariant/setup failures that cannot be returned through the API, such as worker-thread creation in `src/store/adapter.rs`. In production library paths, avoid `unwrap`; it is primarily acceptable in tests and demos where failure should abort the scenario.
- Ignore send failures explicitly with `let _ = ...` only when receiver shutdown makes the result irrelevant, as in the worker reply paths in `src/store/adapter.rs`.

## Logging

**Framework:** `println!` / `eprintln!` in executable demos; no library logging framework is configured.

**Patterns:**
- Keep reusable library modules under `src/event.rs`, `src/memory/`, `src/models/`, `src/store/`, `src/relay/`, and `src/transport/` free of routine console output; expose state and failures as return values or event streams.
- Use `println!` for demo progress and protocol events and `eprintln!` for operational failures in `src/demos/relay_common.rs`, `src/demos/timeline_nak.rs`, `src/demos/serve_jsonl.rs`, and `src/demos/serve_nak.rs`.
- Prefix demo output with a stable component label such as `[relay]`, `[driver]`, `[store]`, or `[connection_id]`, following `src/demos/relay_common.rs` and `src/demos/serve_nak.rs`.

## Comments

**When to Comment:**
- Use `//!` module documentation to state the module's abstraction and scope, as in `src/lib.rs`, `src/event.rs`, `src/models/mod.rs`, and `src/transport/socket.rs`.
- Use comments to explain protocol semantics, concurrency invariants, compatibility boundaries, and non-obvious ordering—not to narrate ordinary syntax. The compatibility note in `src/lib.rs` and matching semantics in `src/event.rs` are representative.
- Keep implementation comments adjacent to the invariant they protect; document why bounded channels, epochs, snapshot ordering, or ignored sends are correct when modifying `src/transport/connection.rs`, `src/models/`, or `src/store/adapter.rs`.

**JSDoc/TSDoc:**
- Not applicable. Use Rust doc comments (`///`) for every public type, field, trait, and function. Public API documentation patterns are visible in `src/event.rs`, `src/store/mod.rs`, and `src/transport/connection.rs`.
- Include intra-doc links such as [`Filter::matches`] and fenced `rust,no_run` examples when they materially improve API usage, following `src/event.rs` and `README.md`.

## Function Design

**Size:** Keep pure helpers small and single-purpose, as with `candidate_wins`, `Event::has_tag_value`, and test fixture builders in `src/event.rs` and `src/models/tests.rs`. Split long-running async behavior into explicit driver/helper functions, following the socket driver organization in `src/transport/connection.rs`.

**Parameters:** Accept borrowed views (`&str`, `&[Filter]`, `&Event`) for read-only synchronous work and convert to owned values only when crossing async/thread boundaries, as in `AsyncEventStore::query` and `AsyncStore::request` in `src/store/adapter.rs`. Use `impl Into<Arc<str>>` or `impl AsRef<Path>` for ergonomic constructor inputs, as in `src/relay/backends/nak.rs`, `src/relay/backends/jsonl.rs`, and `src/transport/socket.rs`.

**Return Values:** Use concrete structs/enums for public state, `Option` for absence, and `Result` for failure. Use `Arc<Event>` for shared event ownership across stores and streams (`src/store/mod.rs`, `src/models/tests.rs`), and boxed/pinned trait objects only at dynamic transport or stream boundaries (`src/transport/connection.rs`, `src/streams/mod.rs`).

## Module Design

**Exports:** Keep implementation modules private and curate their public surface through subsystem `mod.rs` files, as in `src/memory/mod.rs`, `src/models/mod.rs`, and `src/store/mod.rs`. Re-export the ergonomic public API from `src/lib.rs`; avoid exposing test helpers or driver internals unnecessarily.

**Barrel Files:** `src/lib.rs` is the crate-level barrel, while `src/relay/mod.rs`, `src/transport/mod.rs`, `src/memory/mod.rs`, and `src/store/mod.rs` are subsystem barrels. Add a new source file to its owning `mod.rs`, then selectively `pub use` only the intended API. The currently unregistered `src/streams/mod.rs` demonstrates why every new root module must also be declared in `src/lib.rs`.

---

*Convention analysis: 2026-08-29*
