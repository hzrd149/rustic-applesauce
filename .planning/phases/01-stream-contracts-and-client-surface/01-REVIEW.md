---
phase: 01-stream-contracts-and-client-surface
reviewed: 2026-08-31T17:49:32Z
depth: standard
files_reviewed: 15
files_reviewed_list:
  - Cargo.toml
  - README.md
  - src/lib.rs
  - src/main.rs
  - src/demos/mod.rs
  - src/demos/relay_common.rs
  - src/demos/relay_websocket.rs
  - src/relay/protocol.rs
  - src/streams/driver.rs
  - src/streams/mod.rs
  - src/streams/multicast.rs
  - src/streams/operation.rs
  - src/streams/read.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
findings:
  critical: 2
  warning: 3
  info: 0
  total: 5
status: issues_found
---

# Phase 1: Code Review Report

**Reviewed:** 2026-08-31T17:49:32Z
**Depth:** standard
**Files Reviewed:** 15
**Status:** issues_found

## Summary

The surviving source files named by all Phase 1 summaries were cross-checked against `git diff 8f97644..HEAD`; deleted implementations and planning artifacts were excluded. The library's 49 enabled tests pass, but the retained client product is not usable end to end: Cargo registers no executable, the dormant demo no longer compiles against the public API, and no concrete bridge connects `ManagedSocket` to `Nip01Codec`. The protocol's former integration suite is also disabled wholesale.

## Narrative Findings (AI reviewer)

## Critical Issues

### CR-01: Retained WebSocket executable is neither registered nor compilable

**Classification:** BLOCKER
**File:** `Cargo.toml:5`
**Also affected:** `src/demos/relay_websocket.rs:2-14`
**Issue:** `autobins = false` disables automatic discovery of `src/main.rs`, but the manifest supplies no `[[bin]]` target. Consequently `cargo run -- relay-websocket` fails with “a bin target must be available,” and `cargo check --all-targets` never checks the advertised demo. If the binary is registered, it still fails because it imports removed root exports (`Multiplex`, `Nip01Codec`, `Relay`, and `websocket_socket`), and `websocket_socket` no longer exists anywhere in production source. This makes the retained executable path dead and lets the release gate report a false success.
**Fix:** Register `src/main.rs` explicitly with a `[[bin]]` entry (or remove `autobins = false`), migrate the demo to canonical module paths and the fallible current constructor, and require `cargo check --bin <name>` in the release gate.

### CR-02: No concrete adapter connects the WebSocket transport to the typed relay layer

**Classification:** BLOCKER
**File:** `src/relay/protocol.rs:50-55`
**Also affected:** `src/relay/protocol.rs:361-416`, `src/transport/connection.rs:468-543`
**Issue:** `Nip01Codec<S>` implements `TypedRelaySocket` only when `S: RawRelaySocket`, but the retained `ManagedSocket` implements neither `RawRelaySocket` nor the required `Source`/`Sender`/`Duplex` contracts. A repository-wide implementation scan finds no production implementation of `RawRelaySocket` at all. Removing `src/transport/socket.rs` therefore severed the only bridge between the two retained public layers: users can construct a managed WebSocket or manipulate generic protocol types, but cannot construct the advertised typed NIP-01 WebSocket client stack.
**Fix:** Add a retained WebSocket adapter (or implement the stream and `RawRelaySocket` contracts directly for `ManagedSocket`) that maps `ConnectionEvent::Frame` to frames while preserving lifecycle events as the parent type. Add a compiling end-to-end construction test using only public canonical APIs.

## Warnings

### WR-01: The entire protocol test suite is permanently disabled

**Classification:** WARNING
**File:** `src/relay/protocol.rs:676`
**Issue:** `#[cfg(all(test, any()))]` is always false, so roughly 380 lines of codec, WebSocket, reconnect, cancellation, and backend tests never compile or run. This is why stale imports and removed constructors remain undetected while the reported suite stays green. The tests are not merely ignored; Rust does not type-check them.
**Fix:** Split retained client tests from tests for deleted backends, enable the retained module with `#[cfg(test)]`, and delete or archive tests that belong to deferred Unix/NAK implementations instead of hiding all protocol coverage behind `any()`.

### WR-02: Relay decoding accepts malformed terminal messages with trailing fields

**Classification:** WARNING
**File:** `src/relay/protocol.rs:245-269`
**Issue:** Unlike the client decoder's `CLOSE` and `EVENT` branches, the relay decoder does not validate exact array lengths. Inputs such as `["EOSE","sub","unexpected"]`, `["NOTICE","message",false]`, or an `EVENT` with trailing fields are accepted. A malformed or nonconforming relay can therefore trigger request completion as if it sent a valid terminal message, masking protocol corruption.
**Fix:** Validate the exact length for each fixed-shape relay message before extracting fields (`EVENT` 3, `OK` 4, `EOSE` 2, `CLOSED` 3, `NOTICE` 2), and add negative decode tests for both missing and trailing fields.

### WR-03: The documented `OperationSpec` example does not type-check

**Classification:** WARNING
**File:** `README.md:22-39`
**Issue:** `OperationSpec::new` requires the activator to return a `BoxStream<Result<T, E>>`, but the example returns the concrete `stream::Iter` of plain strings. The fence lacks the `no_run`/doctest form used elsewhere, so `cargo test --doc` does not validate it despite the README calling the audit executable and its examples compiling.
**Fix:** Return `Box::pin(stream::iter([Ok("first"), Ok("second")]))` with an explicit `BoxStream<Result<_, _>>` type (or make the constructor generic over the inner stream), and move the example into a rustdoc-tested public item or add a README example compile test.

---

_Reviewed: 2026-08-31T17:49:32Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
