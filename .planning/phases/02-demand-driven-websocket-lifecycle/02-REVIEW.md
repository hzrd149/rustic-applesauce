---
phase: 02-demand-driven-websocket-lifecycle
reviewed: 2026-09-02T21:05:24Z
depth: standard
files_reviewed: 8
files_reviewed_list:
  - src/streams/share.rs
  - src/streams/operators.rs
  - src/streams/mod.rs
  - src/transport/websocket.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
  - src/relay/protocol.rs
  - src/demos/relay_common.rs
findings:
  critical: 3
  warning: 2
  info: 0
  total: 5
status: issues_found
---

# Phase 02: Code Review Report

**Reviewed:** 2026-09-02T21:05:24Z
**Depth:** standard
**Files Reviewed:** 8
**Status:** issues_found

## Narrative Findings (AI reviewer)

## Summary

The demand lifecycle, WebSocket adapter, and relay operation boundary contain three shipping blockers. Most importantly, the supposedly finite session tree still shares one command queue across every physical transport, so a command admitted by a dying session can execute on a replacement session. The native adapter also classifies an unframed EOF as clean completion, and public configuration validation reports unrelated WebSocket-bound failures as an event-capacity error. Two additional coverage/design defects explain why these paths remain green: the prior connection and relay suites are compiled out wholesale, and the project retains two divergent native WebSocket implementations.

## Critical Issues

### CR-01: Queued commands can cross from a failed session into its replacement

**File:** `src/transport/connection.rs:580-582, 792-799, 1108-1120`

**Issue:** `Shared.commands` and the driver's receiver live for the entire `SocketDriver`, not for one physical session. `ConnectionLease::send` checks the latest state and then enqueues into that global queue. If `run_open` selects an incoming disconnect while a send is already queued, the command remains in the receiver. After fresh demand creates a replacement transport, `run_open` can consume and write that stale command on the replacement. This directly violates the phase's atomic old-tree disposal guarantee and can replay a NIP-01 request or event on a connection that never owned the originating operation.

**Fix:** Make the outbound command channel session-local and replace/drop it atomically with the transport. At minimum, close and drain the current session queue with a terminal error before allowing reconstruction, and have each lease/send handle address only that session-local sender. Do not reuse a single driver-lifetime receiver across physical sessions.

### CR-02: Premature WebSocket EOF is silently classified as a clean completion

**File:** `src/transport/connection.rs:531-535, 1097-1106`

**Issue:** `TokioTransport::poll_next` returns `None` when the underlying WebSocket stream ends without a close frame. `run_open` maps every `None` to `OpenExit::Completed`, which does not record failure history or emit a factual abnormal-close error. A TCP reset/EOF can therefore bypass the required abnormal-close classification and construction backoff. The separate `ColdWebSocket` adapter correctly turns this condition into `RemoteClose { code: None, ... }`, demonstrating behavioral drift between the two adapters.

**Fix:** Track whether a normal code-1000 close frame was observed. Return `Err(ConnectionError::RemoteClosed(None))` (or the equivalent typed abnormal-close variant) when the stream ends first, and reserve `None` for an observed normal close. Add an actual managed-path test that drops the peer TCP stream without sending a close frame.

### CR-03: Invalid WebSocket bounds are reported as an unrelated event-capacity error

**File:** `src/transport/connection.rs:431-434`

**Issue:** `ConnectionConfig::validate` maps every `WebSocketConfig::validate` failure to `ConnectionConfigError::ZeroEventCapacity`. Callers configuring a zero close timeout, zero message/frame size, or inverted write bounds receive a false diagnosis. This breaks the typed public validation contract and prevents applications from correcting the actual unsafe configuration.

**Fix:** Add a `ConnectionConfigError::InvalidWebSocketConfig(WebSocketError)` (or explicit variants for the WebSocket constraints), preserve it as the source error, and map `websocket.validate()` into that variant rather than `ZeroEventCapacity`.

## Warnings

### WR-01: The established connection and relay regression suites are disabled

**File:** `src/transport/connection.rs:1152`, `src/relay/protocol.rs:696`

**Issue:** Both large historical suites are guarded by `#[cfg(any())]`, which is always false. Only two small tests remain active in each module. The disabled tests include cancellation, saturation, reconnect, request cleanup, publication routing, malformed frames, and real local-WebSocket coverage. `cargo test --lib` therefore reports 54 tests while silently excluding most of the behavior most likely to regress during this migration. Stale, non-compiling identifier-bearing tests are being retained as dead source instead of migrated or deliberately removed.

**Fix:** Port still-valid behavioral tests to the epoch-free API and restore them under `#[cfg(test)]`. Delete tests that assert the retired architecture. Keep the suite compiling continuously so API changes cannot evade lifecycle regression coverage.

### WR-02: Two native WebSocket adapters implement contradictory terminal semantics

**File:** `src/transport/connection.rs:478-571`, `src/transport/websocket.rs:190-235`

**Issue:** `ColdWebSocket::session` and `TokioTransport` each perform their own tungstenite connect/read/control/close adaptation. They already disagree on premature EOF (typed abnormal error versus normal stream completion), and the managed production path uses the duplicate in `connection.rs`. This defeats the phase's stated single-adapter boundary and makes future close/control fixes likely to land in only one implementation.

**Fix:** Extract one native bounded WebSocket transport adapter and have both the cold specification and managed connector construct that same implementation. Keep close classification, Ping/Pong flushing, EOF handling, and configuration forwarding in that single boundary.

---

_Reviewed: 2026-09-02T21:05:24Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
