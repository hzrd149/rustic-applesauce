---
phase: 01-stream-contracts-and-client-surface
reviewed: 2026-09-01T13:33:50Z
depth: standard
files_reviewed: 16
files_reviewed_list:
  - Cargo.toml
  - README.md
  - src/demos/mod.rs
  - src/demos/relay_common.rs
  - src/demos/relay_websocket.rs
  - src/lib.rs
  - src/main.rs
  - src/relay/mod.rs
  - src/relay/protocol.rs
  - src/streams/driver.rs
  - src/streams/mod.rs
  - src/streams/multicast.rs
  - src/streams/operation.rs
  - src/streams/read.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
findings:
  critical: 3
  warning: 0
  info: 0
  total: 3
status: issues_found
---

# Phase 01: Code Review Report

**Reviewed:** 2026-09-01T13:33:50Z
**Depth:** standard
**Files Reviewed:** 16
**Status:** issues_found

## Summary

The scoped client surface compiles and its 55 all-target tests pass, but three lifecycle defects remain. Operations opened while the shared transport is already connected can wait forever without sending, shutdown notifications can be lost in multiple driver wait loops, and request cancellation is silently discarded when the command queue is full. These failures violate the phase's demand, deterministic shutdown, and observable bounded-cancellation contracts.

## Narrative Findings (AI reviewer)

## Critical Issues

### CR-01: Operations started on an already-open shared connection never send

**Classification:** BLOCKER
**File:** `src/relay/protocol.rs:592-615`
**Also affected:** `src/relay/protocol.rs:653-672`, `src/transport/connection.rs:506-511`, `src/transport/connection.rs:835-836`
**Issue:** Both request and publish operations subscribe to the transport's non-replaying multicast event feed and, when `connection_epochs` is enabled, send only after observing a future `ConnectionEvent::Opened`. `ManagedSocket::subscribe` creates demand but does not emit the current open epoch, and the driver publishes `Opened` only when a transport first connects. Therefore any operation started while another operation or keep-alive lease already holds the connection open misses the prior `Opened` event and waits indefinitely. This breaks the defining shared-connection use case; it also makes the demo's request-then-publish flow time out whenever the connection remains in keep-alive after the request.
**Fix:** Seed each operation from the socket's current epoch as part of an atomic subscribe/current-state handshake, or make the typed parent stream replay the latest lifecycle state before live events. Ensure subscribing cannot race with an epoch transition. Add concurrent and sequential tests that start a second request and a publish while the first connection epoch is already open and assert that each wire message is sent on that same epoch.

### CR-02: Shutdown and demand-change wakeups can be lost, leaving the driver stuck

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:787-825`
**Also affected:** `src/transport/connection.rs:887-895`, `src/transport/connection.rs:898-963`, `src/transport/connection.rs:549-553`
**Issue:** The connection loops check `should_stop`/demand before constructing `self.shared.changed.notified()` inside `tokio::select!`. `ManagedSocket::shutdown` uses `Notify::notify_waiters`, which stores no permit when no waiter is registered. If shutdown or a final lease drop occurs between the condition check and waiter registration, the notification is lost. The connect loop may then remain blocked until its timeout, the backoff loop until its retry deadline, and the open loop indefinitely while an otherwise quiet transport remains open. This contradicts synchronous, prompt shutdown and makes awaiting `SocketDriver` nondeterministic. The generic `Shutdown::cancelled` implementation correctly demonstrates the missing race-safe pattern by registering `notified()` before rechecking state.
**Fix:** In every lifecycle loop, create/pin the notification future before checking the permanent predicate, then select on that registered future; alternatively replace the ad-hoc atomic/`Notify` pair with the existing race-safe `Shutdown` primitive plus a separate demand-generation signal. Add deterministic barrier-controlled tests that trigger shutdown and last-demand release in the check-to-wait window for connecting, backing off, open, and idle states.

### CR-03: Dropping a request can silently fail to send CLOSE when the queue is saturated

**Classification:** BLOCKER
**File:** `src/relay/protocol.rs:703-711`
**Also affected:** `src/relay/protocol.rs:436-440`, `src/transport/connection.rs:524-547`
**Issue:** `CloseReqOnDrop::drop` ignores the result of `close_req`, and the managed transport implements that path with one non-blocking `try_send`. If the bounded command queue is full, `LeaseSendError::Saturated` is discarded and no CLOSE reaches the relay. When another operation keeps the shared connection alive, the abandoned server subscription remains active, continuing to consume relay work and broadcast capacity; unrelated subscribers can then lag with no indication that cancellation failed. The existing cancellation test exercises only an empty queue and cannot establish cancellation under the bounded-admission condition central to this phase.
**Fix:** Move cancellation into a driver-owned operation registry or a dedicated out-of-band cancellation path that cannot be lost to ordinary write saturation. If best-effort cancellation is an intentional public contract, surface the failed cancellation as a typed observable parent/lifecycle outcome and force connection teardown when cleanup cannot be queued. Add a capacity-one test that fills the command queue, drops a live request, and proves either CLOSE delivery or explicit teardown/failure observation.

---

_Reviewed: 2026-09-01T13:33:50Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
