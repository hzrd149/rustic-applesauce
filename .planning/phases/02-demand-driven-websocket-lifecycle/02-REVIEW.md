---
phase: 02-demand-driven-websocket-lifecycle
reviewed: 2026-09-02T19:15:20Z
depth: standard
files_reviewed: 11
files_reviewed_list:
  - src/streams/operators.rs
  - src/streams/share.rs
  - src/streams/multicast.rs
  - src/streams/mod.rs
  - src/transport/websocket.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
  - src/lib.rs
  - src/relay/protocol.rs
  - src/demos/relay_websocket.rs
  - README.md
findings:
  critical: 6
  warning: 1
  info: 0
  total: 7
status: issues_found
---

# Phase 02: Code Review Report

**Reviewed:** 2026-09-02T19:15:20Z
**Depth:** standard
**Files Reviewed:** 11
**Status:** issues_found

## Summary

The scoped files compile and all 84 all-target tests pass, but the production relay demo still uses the pre-Phase-02 managed connection implementation. The new cold/shared WebSocket and passive backoff primitives are not composed into that path. As a result, the shipped path retains autonomous reconnects and public generation correlation, bypasses the configured WebSocket resource limits, mishandles clean close, uses the wrong keep-alive default, and does not enforce bounded local close. Several tests affirm these obsolete behaviors rather than the locked Phase 02 contract.

## Narrative Findings (AI reviewer)

## Critical Issues

### CR-01: Production transport still owns an autonomous reconnect supervisor

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:945-1075`
**Issue:** `DriverRunner::run` loops while demand exists and, after either setup or established-session failure, runs `back_off` and invokes the connector again. This is the exact manager-owned reconnect loop prohibited by D-10/D-12. An operation does not terminate with its failed finite session; merely retaining demand causes network work and replacement sessions. The behavior is also exposed as `will_retry` at lines 1016-1039.
**Fix:** Remove retry ownership from `DriverRunner`. Make one demanded source produce one finite connection attempt/session and terminate on failure. Put `ConstructionBackoff::wait` in a caller-owned cold factory upstream of `Shared`, so only explicit downstream resubscription can request a replacement.

### CR-02: Configured WebSocket bounds are bypassed by the actual public client path

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:472-483`
**Issue:** `managed_socket`, which is used by the demo and README, connects with `connect_async` and default tungstenite configuration. The bounded `WebSocketConfig` and `connect_async_with_config` implementation in `src/transport/websocket.rs` are never referenced outside that module's tests. Therefore untrusted relays are not constrained by the advertised message, frame, or write-buffer limits, defeating T-02-07 and CONN-07.
**Fix:** Have the public managed transport compose `ColdWebSocket::with_config` (or pass the validated `TungsteniteConfig` to its connector) and remove the duplicate unconfigured connector path. Add an end-to-end connector-capture test through `managed_socket` proving the exact limits reach tungstenite.

### CR-03: Normal close code 1000 is treated as a retryable failure

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:503-520`
**Issue:** Every peer `Message::Close`, including code 1000, becomes `ConnectionError::RemoteClosed`; `run_open` then routes it to the retry loop. This contradicts D-22, under which only 1000 completes normally and must not advance backoff or reconnect. The test `clean_remote_close_retries_while_demand_remains` explicitly locks in the wrong behavior.
**Fix:** Use one shared close classifier in the production transport. Return normal stream completion for code 1000, preserve code/reason in a typed failure for every other close/EOF outcome, and assert that normal completion neither records a failure nor reconstructs a session without explicit resubscription.

### CR-04: Local teardown has no close-handshake deadline

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:1078-1144`
**Issue:** Shutdown and idle teardown directly await `transport.close()` with no timeout. An unresponsive peer can therefore prevent the explicit driver from finishing indefinitely. `ConnectionConfig` has no close-timeout setting, while the separate unused `WebSocketConfig::close_timeout` never reaches this path. This violates D-23 and T-02-09.
**Fix:** Carry a validated close timeout into the active transport and wrap graceful close/read/flush driving in `tokio::time::timeout`; after expiry, drop the transport and complete shutdown. Add a paused-time test through `managed_socket` with a peer that never answers Close.

### CR-05: Public connection lifecycle remains generation-bearing

**Classification:** BLOCKER
**File:** `src/relay/protocol.rs:17-130`
**Issue:** The public protocol seam still exposes `open_generation`, `disconnected_generation`, `events_with_open_generation`, and `send_at_epoch`, backed by public `SessionId` fields in `ConnectionState`/`ConnectionEvent`. `RelayCapabilities::WIRE` also advertises `connection_generations`, and request/publication operations automatically resend when a new generation opens. This directly violates D-02/D-24 and allows the retained protocol layer to keep operations alive across transport replacement instead of ending the old tree atomically.
**Fix:** Remove generation/session correlation from public transport and relay traits/events. A finite session should deliver untagged frames plus a terminal parent outcome; operation retry must be a new downstream factory subscription after the old operation tree has ended.

### CR-06: Backoff stability and 60-second keep-alive settings are not used by production

**Classification:** BLOCKER
**File:** `src/transport/connection.rs:393-401`
**Issue:** The public connection defaults to a 30-second idle timeout, not the locked 60 seconds. Separately, `ConstructionBackoff` implements a 60-second stability reset but is never instantiated in production. The active driver instead clears `attempt` immediately on every successful handshake (lines 1003-1006) and always applies attempt 1 after an established-session failure (lines 1023-1025). Consequently unstable sessions never accumulate bounded exponential backoff and handshake success prematurely erases failure pressure, contrary to D-06/D-07/D-11/D-15.
**Fix:** Make the shared ref-count reset default 60 seconds in the actual managed composition, and use one production `ConstructionBackoff` whose `record_open`, failure classification, and stable-interval refresh are tied to the same finite session. Remove the legacy `attempt = 0` handshake reset.

## Warnings

### WR-01: The epoch-free regression test intentionally avoids detecting the real API

**Classification:** WARNING
**File:** `src/relay/protocol.rs:945-949`
**Issue:** `retained_wire_protocol_is_epoch_free` searches only for constructed spellings such as `connection_epochs` and `send_req_at_epoch`. The production file uses `connection_generations`, `send_req_for_generation`, `events_with_open_generation`, and literal `epoch` fields, so the test passes while the forbidden design remains pervasive. This makes the phase's source audit unreliable.
**Fix:** Test the actual prohibited vocabulary and, preferably, use compile-fail/public API tests that prove generation-bearing methods and fields are absent rather than fragile substring checks.

---

_Reviewed: 2026-09-02T19:15:20Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
