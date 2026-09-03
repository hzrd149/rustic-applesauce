---
phase: 02-demand-driven-websocket-lifecycle
reviewed: 2026-09-03T17:14:29Z
depth: standard
files_reviewed: 7
files_reviewed_list:
  - src/demos/relay_common.rs
  - src/relay/protocol.rs
  - src/streams/mod.rs
  - src/streams/share.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
  - src/transport/websocket.rs
findings:
  critical: 2
  warning: 1
  info: 0
  total: 3
status: issues_found
---

# Phase 02: Code Review Report

**Reviewed:** 2026-09-03T17:14:29Z
**Depth:** standard
**Files Reviewed:** 7
**Status:** issues_found

## Summary

The seven Phase 02 source files were reviewed in full at standard depth. `cargo test --all-targets` passes all 87 tests, and `cargo clippy --all-targets -- -D warnings` passes, but neither check covers the two terminal-behavior defects below. Unsupported finite operations can wait forever for terminal signals the backend explicitly says it cannot provide, and the cold WebSocket path drops a peer-initiated normal close before driving the required reply. The connection manager also retains a large disabled predecessor implementation beside the active implementation.

## Critical Issues

### CR-01: Unsupported terminal capabilities leave operations pending indefinitely

**Classification:** BLOCKER
**File:** `src/relay/protocol.rs:570-575,633-642`
**Issue:** `request()` and `publish()` emit `CapabilityMissing` when the backend declares that it cannot provide EOSE or publish acknowledgements, but then proceed into their normal receive loops. A finite request against a backend without EOSE and a publication against a backend without publish acknowledgements can therefore remain pending forever, waiting for the exact terminal signal that capability negotiation established is unavailable. This also retains connection demand and prevents callers from reliably completing these finite operations.
**Fix:** Make a missing capability terminal for operations whose completion depends on it, or define and enforce a backend-specific alternative terminal contract. For example:

```rust
if mode == ReqMode::Request && !capabilities.eose {
  yield ReqEvent::CapabilityMissing(RelayCapability::Eose);
  yield ReqEvent::Completed;
  return;
}

if !capabilities.publish_ack {
  yield PublishEvent::CapabilityMissing(RelayCapability::PublishAck);
  yield PublishEvent::Completed;
  return;
}
```

Add tests using a `TypedRelaySocket` with each capability set to `false` and an event stream that never terminates; assert that the operation stream terminates without needing an external disconnect.

### CR-02: Cold sessions drop peer-initiated normal closes before flushing the reply

**Classification:** BLOCKER
**File:** `src/transport/websocket.rs:202-207,351-373`
**Issue:** `NativeTransport::poll_next` converts a received normal close frame directly to `None`. The managed connection happens to call `transport.close()` after observing that completion, but `ColdWebSocket::session` simply exits its loop and drops the transport. Tungstenite queues the mandatory reply to a peer close and requires continued `read`, `write`, or `flush` calls to drive the close handshake; dropping here can leave the peer without the reply and turns a purportedly clean close into an abrupt TCP teardown.
**Fix:** Ensure the cold-session owner drives bounded teardown after the adapter reports normal completion, using the configured deadline, and surface a teardown failure if appropriate. For example, after the receive loop:

```rust
let closed = bounded_close(config.close_timeout, transport.close()).await;
if !closed {
  yield Err(WebSocketError::Transport(
    "timed out completing WebSocket close handshake".into(),
  ));
}
```

Add a real in-memory WebSocket pair test where the server initiates code 1000 and verifies that it receives the client's close reply before the cold stream completes.

## Warnings

### WR-01: Disabled predecessor connection manager duplicates the active lifecycle implementation

**Classification:** WARNING
**File:** `src/transport/connection.rs:979-1237`
**Issue:** A roughly 260-line predecessor `DriverRunner` and `OpenExit` implementation remains behind `#[cfg(any())]` immediately before the active runner and session-stream implementation. This code can never compile, test, or run, yet it duplicates the most concurrency-sensitive lifecycle, retry, command-draining, and shutdown logic in the module. Future fixes can easily be applied to the wrong copy, and review/search results already mix obsolete fields and semantics with the live implementation.
**Fix:** Remove the disabled implementation. Preserve any still-useful rationale as short invariant comments adjacent to `DriverRunner::run` and `managed_session_stream`, with behavior protected by tests rather than an uncompiled code copy.

---

_Reviewed: 2026-09-03T17:14:29Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
