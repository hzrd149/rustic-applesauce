---
phase: 03-typed-single-relay-operations
reviewed: 2026-09-04T17:43:20Z
depth: standard
files_reviewed: 10
files_reviewed_list:
  - src/relay/protocol.rs
  - src/relay/mod.rs
  - src/streams/operation.rs
  - src/streams/operators.rs
  - src/streams/read.rs
  - src/streams/mod.rs
  - src/lib.rs
  - src/demos/relay_common.rs
  - src/demos/relay_websocket.rs
  - README.md
findings:
  critical: 3
  warning: 1
  info: 0
  total: 4
status: issues_found
---

# Phase 03: Code Review Report

**Reviewed:** 2026-09-04T17:43:20Z
**Depth:** standard
**Files Reviewed:** 10
**Status:** issues_found

## Narrative Findings (AI reviewer)

## Summary

The typed request, subscription, and publish paths compile and the full formatting, test, doctest, and Clippy gates pass. Adversarial tracing nevertheless found three correctness failures in the public operation contract and one obsolete public API that contradicts the phase's documented surface. In particular, invalid empty requests are sent on the wire, finite-request cleanup is deferred past its terminal value, and an admitted operation can terminate silently when its event view closes.

## Critical Issues

### CR-01: Empty filter lists produce an invalid NIP-01 REQ

**File:** `src/relay/protocol.rs:839`
**Issue:** `subscribe` and `request_attempt` validate only the multiple-filter capability, then pass an empty `Vec<Filter>` to `send_req` (the second occurrence is at line 940). `ClientMessage::to_json` consequently serializes `["REQ", id]`, even though this module's own decoder rejects that shape because a REQ requires at least one filter. Public callers can therefore activate an operation which is admitted locally but sends a structurally invalid protocol message and then waits until timeout or disconnection instead of failing at activation.
**Fix:** Add a typed invalid-input variant to `RelayOperationError` and reject `filters.is_empty()` in both activators before allocating a view or sending. Also make `ClientMessage::to_json` reject `ClientMessage::Req` with no filters (or introduce a validated non-empty filter collection) so direct users cannot serialize the invalid shape.

### CR-02: Finite-request cleanup does not happen when EOSE is emitted

**File:** `src/relay/protocol.rs:993-996`
**Issue:** On correlated EOSE the async generator yields `RequestEvent::Eose` before returning. Suspension at `yield` means the `CloseReqOnDrop` lease remains armed, transport demand remains held, and no CLOSE is attempted until the consumer polls once more or drops the operation. A normal consumer can treat EOSE as terminal and retain the fused-looking stream without another poll; the README example at lines 160-163 does exactly that by breaking while the `request` binding stays alive. This violates the documented claim that a finite request completes at EOSE and can keep a connection/subscription alive unexpectedly.
**Fix:** Perform terminal cleanup before exposing EOSE, for example add a shared `attempt_close` operation usable from the generator and call it before `yield Ok(RequestEvent::Eose)`. Ensure the terminal state/lease is released as part of delivering the terminal item (a small custom stream state machine may be needed if immediate fused state is part of the contract). Add a test that asserts CLOSE and demand release immediately after the EOSE poll, without a subsequent `next()` or drop.

### CR-03: Closing the reply view silently completes admitted operations

**File:** `src/relay/protocol.rs:876-904`
**Issue:** All three typed operation loops (`subscribe` here, `request_attempt` at lines 973-1004, and `publish_attempt` at lines 1137-1171) fall out normally when `relay_events()` returns `None`. After successful admission that is not a successful protocol terminal: requests need EOSE/CLOSED and publishes need a correlated OK. The publish case is especially dangerous because an unknown post-admission outcome becomes an empty, apparently normal stream instead of `PublishError::Indeterminate`; request/subscription transport loss can likewise disappear as plain completion. `TypedRelaySocket` is public and permits finite event views, so correctness cannot rely on every implementation manufacturing a final parent event.
**Fix:** Make abnormal view closure representable at the socket boundary (for example `relay_events` items or termination metadata should carry a typed parent/closure error), and map closure after admission to `Transport` or `Indeterminate` as appropriate. At minimum, add a dedicated `EventStreamEnded` error variant for each operation family and yield it after the loop. Add tests that drop the event sender after admission without first emitting a terminal parent value.

## Warnings

### WR-01: Legacy `req` remains public and bypasses Phase 03 contracts

**File:** `src/relay/protocol.rs:910-913`
**Issue:** `Relay::req` is still a public operation path returning `BoxStream<ReqEvent<_>>`, while the phase documentation says subscription methods return inert `OperationSpec` factories with typed errors and relay-wide NOTICE/decode values isolated under `Relay::diagnostics`. This legacy path allocates its correlation ID and captures capabilities before first poll (lines 1015-1020), emits stringified admission errors, and duplicates NOTICE/decode diagnostics into the operation. `ReqEvent` is also re-exported at `src/relay/mod.rs:64`. Keeping this path public creates two incompatible lifecycle and error contracts and lets users accidentally avoid the guarantees introduced by this phase.
**Fix:** Remove or make `req`, `req_with_mode`, and `ReqEvent` non-public for v0.1. If compatibility is required, deprecate them explicitly, document the weaker semantics, and implement the wrapper on top of `subscribe` without pre-poll side effects or duplicated diagnostics.

---

_Reviewed: 2026-09-04T17:43:20Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
