---
phase: 01-stream-contracts-and-client-surface
plan: 16
subsystem: relay-transport
tags: [tokio, websocket, nip01, multiplex, epochs]
requires:
  - phase: 01-stream-contracts-and-client-surface
    provides: atomic managed-socket epoch snapshots and typed stale sends
provides:
  - atomic open-epoch forwarding through the retained Multiplex composition
  - epoch-bound REQ admission and factual Opened epoch attribution
  - deterministic already-open and reconnect-admission regressions
affects: [relay-protocol, transport-lifecycle, phase-01-verification]
actuals:
  tokens: 3239
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [atomic-wrapper-forwarding, epoch-bound-command-admission, stale-epoch-retry]
key-files:
  created: []
  modified: [src/relay/protocol.rs, src/transport/connection.rs]
key-decisions:
  - "Epoch-aware request success is acknowledged only by the transport epoch that admitted the frame."
  - "Multiplex delegates its atomic subscription and snapshot operation to the inner typed socket unchanged."
patterns-established:
  - "Typed relay wrappers map event values while forwarding lifecycle snapshots atomically."
  - "A stale startup attempt waits for a distinct Opened epoch instead of relabeling or replaying across transports."
requirements-completed: [STRM-03, REL-01]
coverage:
  - id: D1
    description: "Requests and publishes created through Multiplex on an already-open managed connection complete without reconnecting."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "src/relay/protocol.rs#multiplex_request_started_on_open_epoch_sends_without_reconnect and multiplex_publish_started_on_open_epoch_sends_without_reconnect"
        status: pass
    human_judgment: false
  - id: D2
    description: "A reconnect between epoch sampling and command admission sends one REQ on the replacement epoch and reports that epoch once."
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "src/relay/protocol.rs#request_reconnect_between_epoch_sample_and_send_admission_sends_once_on_matching_epoch"
        status: pass
    human_judgment: false
duration: 3min
completed: 2026-09-01
status: complete
---

# Phase 01 Plan 16: Epoch-Bound Relay Startup Summary

**Atomic Multiplex snapshots and epoch-checked REQ admission prevent already-open hangs, stale attribution, and reconnect duplicates.**

## Performance

- **Duration:** 3 min
- **Started:** 2026-09-01T15:17:13Z
- **Completed:** 2026-09-01T15:20:04Z
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments

- Forwarded the inner typed socket's event subscription and current epoch through Multiplex without altering message, decode-error, or parent semantics.
- Added a narrow managed transport send route that admits a frame only on its expected connection epoch.
- Made REQ startup derive `ReqEvent::Opened` from the acknowledged carrying epoch and ignore stale startup attempts until a distinct replacement opens.
- Added deterministic regressions for already-open request/publish operations and the observation-to-admission reconnect race.

## Task Commits

1. **Task 1 RED: Multiplex already-open regressions** - `c38814f` (test)
2. **Task 1 GREEN: Preserve open epochs through Multiplex** - `9ce6f51` (fix)
3. **Task 2: Bind REQ admission to connection epochs** - `1d54f3e` (fix)

## Files Created/Modified

- `src/relay/protocol.rs` - Forwards atomic wrapper state, exposes the narrow epoch-aware typed request contract, performs stale-aware retry/deduplication, and contains deterministic regressions.
- `src/transport/connection.rs` - Adds an internal managed-socket route to the existing epoch-checked `ConnectionLease::send` primitive.

## Decisions Made

- Kept the epoch-aware route behind the existing relay/transport contracts; no generic public sending facade, replay abstraction, operation descriptor, or cloneable execution was added.
- Treated `Stale` and `NotOpen` during epoch-aware startup as transition outcomes: the subscribed lifecycle stream supplies the next eligible epoch, while other errors terminate the operation visibly.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

- Warnings-denied Clippy rejected an `is_some` plus `expect` pattern; it was replaced with a let-chain and the complete quality gate passed.

## User Setup Required

None - no external service configuration required.

## Verification

- Both already-open Multiplex regressions passed without a second connection.
- The deterministic reconnect-admission regression passed with one epoch-2 send and one matching Opened outcome.
- Protocol and managed transport suites passed.
- `cargo fmt --all -- --check`, `cargo test --all-targets` (59 tests), `cargo test --doc` (2 doctests), and warnings-denied Clippy all passed.

## Next Phase Readiness

The two Phase 01 verification blockers are closed. The retained client relay composition now preserves current lifecycle state and reports only the epoch that actually admitted a REQ.

## Self-Check: PASSED

- Both modified source files exist.
- Commits `c38814f`, `9ce6f51`, and `1d54f3e` exist.
- All task acceptance criteria and plan-level verification commands pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-09-01*
