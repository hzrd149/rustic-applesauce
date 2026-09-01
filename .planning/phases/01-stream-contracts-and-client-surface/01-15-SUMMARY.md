---
phase: 01-stream-contracts-and-client-surface
plan: 15
subsystem: transport
tags: [tokio, notify, websocket, nip01, lifecycle, backpressure]
requires:
  - phase: 01-stream-contracts-and-client-surface
    provides: retained managed connection and NIP-01 client operation surface
provides:
  - atomic subscribe-before-current-epoch operation startup
  - register-then-recheck lifecycle notification waits
  - observable driver teardown when bounded REQ cleanup cannot enqueue
affects: [relay-transport, protocol-operations, phase-01-verification]
actuals:
  tokens: 4229
  tasks: 3
  commits: 3
tech-stack:
  added: []
  patterns: [subscribe-before-snapshot, register-then-recheck, driver-owned-drop-teardown]
key-files:
  created: []
  modified: [src/transport/connection.rs, src/relay/protocol.rs, src/main.rs]
key-decisions:
  - "Operation streams subscribe before sampling the current epoch and retain epoch-checked sends."
  - "A failed nonblocking REQ CLOSE escalates through synchronous driver shutdown, preserving typed cancellation visibility."
patterns-established:
  - "Notify waits are registered before the associated atomic predicate is rechecked."
requirements-completed: [STRM-03, STRM-05, REL-01]
coverage:
  - id: D1
    description: Requests and publishes started on an already-open shared connection use its current epoch without reconnecting.
    requirement: STRM-03
    verification:
      - kind: integration
        ref: "src/relay/protocol.rs#request_started_on_open_epoch_sends_without_reconnect and publish_started_on_open_epoch_sends_without_reconnect"
        status: pass
    human_judgment: false
  - id: D2
    description: Managed lifecycle waits cannot lose shutdown or demand notifications between predicate checks and waiter registration.
    requirement: STRM-05
    verification:
      - kind: unit
        ref: "cargo test --lib transport::connection -- --nocapture"
        status: pass
    human_judgment: false
  - id: D3
    description: Saturated REQ drop cleanup produces a typed cancellation outcome for surviving observers.
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "src/relay/protocol.rs#dropping_request_with_saturated_command_queue_is_observable"
        status: pass
    human_judgment: false
  - id: D4
    description: The retained crate is formatting-, test-, rustdoc-, and warnings-denied-Clippy clean.
    requirement: REL-01
    verification:
      - kind: other
        ref: "cargo fmt --all -- --check && cargo test --all-targets && cargo test --doc && cargo clippy --all-targets -- -D warnings"
        status: pass
    human_judgment: false
duration: 10min
completed: 2026-09-01
status: complete
---

# Phase 01 Plan 15: Final Runtime Gap Closure Summary

**Current-epoch NIP-01 startup, race-safe Tokio lifecycle waits, and observable bounded cleanup teardown complete the retained client transport contract.**

## Performance

- **Duration:** 10 min
- **Started:** 2026-09-01T14:48:00Z
- **Completed:** 2026-09-01T14:57:57Z
- **Tasks:** 3
- **Files modified:** 3

## Accomplishments

- Added an atomic subscribe/current-state handshake so request and publish operations can start on an already-open shared epoch without waiting for a future `Opened` broadcast.
- Registered every managed-driver `Notify` waiter before rechecking shutdown and demand predicates across dormant, connecting, backoff, open, and keep-alive paths.
- Converted failed bounded REQ drop cleanup into driver-owned shutdown with typed cancellation visibility, while retaining ordinary single-CLOSE cleanup.
- Restored repository formatting and passed all-target tests, doctests, and warnings-denied Clippy.

## Task Commits

1. **Task 1: Trace request and publish startup through an already-open epoch** - `404cb52` (fix)
2. **Task 2: Eliminate lifecycle check-to-wait lost wakeups** - `603d41a` (fix)
3. **Task 3: Make saturated REQ cancellation observable and restore formatting** - `a76f372` (fix)

## Files Created/Modified

- `src/transport/connection.rs` - Adds subscribe-before-state sampling and register-then-recheck lifecycle waits.
- `src/relay/protocol.rs` - Seeds current-epoch operations, makes failed drop cleanup observable, and adds regressions.
- `src/main.rs` - Applies the retained dispatcher's rustfmt wrapping.

## Decisions Made

- Kept the epoch handshake narrow at the managed transport/codec boundary instead of introducing a public replay abstraction.
- Reused permanent, synchronous driver shutdown as the bounded fallback for cleanup enqueue failure, making the outcome visible through `ConnectionEvent::Cancelled`.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

- Warnings-denied Clippy identified a collapsible epoch condition; it was collapsed and the complete quality gate was rerun successfully.

## User Setup Required

None - no external service configuration required.

## Verification

- Already-open request regression: passed.
- Already-open publish regression: passed.
- Managed connection lifecycle suite: 13 passed.
- Saturated cleanup regression: passed.
- Full crate: 58 unit/integration tests and 2 doctests passed; rustfmt and Clippy passed.

## Next Phase Readiness

Phase 01's remaining runtime and formatting gaps are closed. No deferred store, model, server, Unix, JSONL, `nak`, multicast, duplex, or operator surface was restored.

## Self-Check: PASSED

- All three modified source files exist.
- Task commits `404cb52`, `603d41a`, and `a76f372` exist.
- All plan-level verification commands pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-09-01*
