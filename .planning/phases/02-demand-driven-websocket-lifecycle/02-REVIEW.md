---
phase: 02-demand-driven-websocket-lifecycle
reviewed: 2026-09-03T15:48:12Z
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
  critical: 2
  warning: 1
  info: 0
  total: 3
status: issues_found
---

# Phase 02: Code Review Report

**Reviewed:** 2026-09-03T15:48:12Z
**Depth:** standard
**Files Reviewed:** 8
**Status:** issues_found

## Narrative Findings (AI reviewer)

## Summary

The 02-06 runtime repairs and 02-07 regression-suite restoration compile cleanly, and the focused connection and relay suites pass. However, the finite NIP-01 request path leaks its admitted remote subscription at EOSE, and cleanup backpressure from one dropped request can permanently shut down the entire shared relay socket. A connection-state race can also make `wait_open` report success without binding the lease to an open session.

## Critical Issues

### CR-01: Finite requests leak the admitted remote subscription after EOSE

**File:** `src/relay/protocol.rs:604-611`

**Issue:** A NIP-01 `REQ` remains an active subscription after the relay sends `EOSE`; the client must send `CLOSE` when a finite request is done. The `ReqMode::Request` branch instead sets `close.armed = false` before yielding `Completed`, so `CloseReqOnDrop` deliberately skips cleanup when the generator exits. Every successful finite request can therefore leave a live subscription on the relay, which may continue producing events and consuming server/client resources after the local operation has completed.

**Fix:** Queue `CLOSE` for the request ID at EOSE and disarm the drop guard only after cleanup is accepted. For example, call `socket.close_req(id.clone())`; on success set `close.armed = false`, and on failure preserve the guard's documented failure policy or emit a typed cleanup error. Add a test that asserts the sent message sequence is `REQ`, then `CLOSE` after EOSE.

### CR-02: One saturated cleanup permanently shuts down unrelated relay operations

**File:** `src/relay/protocol.rs:682-692`

**Issue:** Dropping any admitted request calls the backend-wide `shutdown()` whenever best-effort `CLOSE` cannot enter the bounded command queue. Queue saturation is a normal, caller-triggerable backpressure condition, not proof that the whole transport is corrupt. A single cancelled request can therefore terminate every other request/publication sharing the socket and permanently prevent subsequent operations. This turns local cleanup pressure into a connection-wide denial of service.

**Fix:** Keep cleanup failure operation-scoped. Expose/report a typed cleanup failure, reserve queue capacity for control messages, or hand cleanup to a bounded driver-owned control path. Do not invoke permanent socket shutdown merely because one `CLOSE` encounters `Saturated`; if shutdown is retained for an actually stopped driver, distinguish that error from ordinary capacity exhaustion.

## Warnings

### WR-01: `wait_open` can return success without capturing a session sender

**File:** `src/transport/connection.rs:760-773`

**Issue:** `wait_open` observes an `Open` state and then separately locks `shared.commands`. The driver can terminate the session and clear that option between those operations. In that interleaving, the method stores `None` in the lease and still returns `Ok(())`; the immediately following `send` fails with `NotOpen`. This violates the method's stated success condition and makes admission nondeterministic at terminal boundaries.

**Fix:** Treat the state and session sender as one synchronized snapshot. Store them under the same mutex, or loop until either an open state with `Some(SessionSender)` is captured or a terminal/stopped state is observed. Add a deterministic connector test that pauses session teardown between the state transition and sender capture.

---

_Reviewed: 2026-09-03T15:48:12Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
