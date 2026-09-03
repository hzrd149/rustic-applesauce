---
phase: 02-demand-driven-websocket-lifecycle
plan: 06
subsystem: transport
tags: [rust, tokio, websocket, lifecycle, backpressure]
requires:
  - phase: 02-demand-driven-websocket-lifecycle
    provides: generic Shared lifecycle and epoch-free relay operation trees through plan 02-05
provides:
  - Session-local outbound command ownership that cannot cross terminal replacement
  - One native tungstenite frame/control/terminal adapter for cold and managed paths
  - Causal public WebSocket configuration validation errors
affects: [02-07, relay-protocol, connection-pool]
actuals:
  tokens: 9277
  tasks: 3
  commits: 2
tech-stack:
  added: []
  patterns: [finite session sender snapshots, shared native WebSocket adapter, causal error chaining]
key-files:
  created: []
  modified:
    - src/streams/mod.rs
    - src/streams/share.rs
    - src/transport/websocket.rs
    - src/transport/connection.rs
key-decisions:
  - "A lease snapshots a session-local sender only after the session opens; terminal disposal records the factual typed error, closes and drains that queue, and removes it before replacement."
  - "Cold and managed WebSocket paths share one generic native adapter; EOF is clean only after an observed code-1000 close."
patterns-established:
  - "Finite command ownership: sender, receiver, terminal result, and transport share one session lifetime."
  - "Boundary validation preserves the originating WebSocketError through Error::source."
requirements-completed: [CONN-01, CONN-02, CONN-03, CONN-04, CONN-05, CONN-06, CONN-07]
coverage:
  - id: D1
    description: A dying session rejects stale commands with its typed terminal error before replacement construction
    requirement: CONN-05
    verification:
      - kind: integration
        ref: cargo test --lib transport::connection::tests::dying_session_command_cannot_cross_into_replacement -- --exact
        status: pass
    human_judgment: false
  - id: D2
    description: Premature WebSocket EOF is abnormal on the managed adapter while normal code 1000 remains clean
    requirement: CONN-07
    verification:
      - kind: integration
        ref: cargo test --lib transport::connection::tests::managed_peer_drop_without_close_is_abnormal -- --exact
        status: pass
      - kind: unit
        ref: cargo test --lib transport::websocket -- --nocapture
        status: pass
    human_judgment: false
  - id: D3
    description: Invalid WebSocket bounds retain precise public causes before runtime allocation
    requirement: CONN-01
    verification:
      - kind: unit
        ref: cargo test --lib transport::connection::tests::websocket_validation_preserves_causal_error -- --exact
        status: pass
    human_judgment: false
duration: 15min
completed: 2026-09-03
status: complete
---

# Phase 02 Plan 06: Managed WebSocket Ownership Boundary Summary

**Finite session-local command ownership, factual WebSocket EOF classification, and causal configuration errors are implemented, verified, and committed by the orchestrator.**

## Performance

- **Duration:** 15 min
- **Started:** 2026-09-03T14:35:00Z
- **Completed:** 2026-09-03T14:50:00Z
- **Tasks:** 3 implementation tasks completed
- **Files modified:** 4 source files plus this summary

## Accomplishments

- Wired the managed constructor to `crate::streams::share::Shared::new` and made duplex demand activate the same finite shared generation.
- Replaced the driver-lifetime command queue with per-session sender snapshots, terminal error memory, queue closure, and draining before replacement.
- Consolidated tungstenite reads, writes, control flushing, close classification, and EOF handling into one native adapter used by cold and managed construction.
- Added precise `WebSocketError` validation variants and `ConnectionConfigError::InvalidWebSocketConfig` source chaining.

## Task Commits

The executor sandbox could not create the worktree `index.lock`, so the orchestrator committed the verified implementation as one recovery commit and the summary as a second metadata commit.

1. **Tasks 1–3: Ownership, native adapter, and causal validation** — committed together by the orchestrator after all targeted checks passed
2. **Plan metadata:** committed separately with this summary

## Files Created/Modified

- `src/streams/mod.rs` - Exposes the reusable `share` module at its canonical path.
- `src/streams/share.rs` - Allows duplex consumers to activate finite shared demand without awaiting an inbound item.
- `src/transport/websocket.rs` - Owns the sole native tungstenite adapter and precise validation errors.
- `src/transport/connection.rs` - Uses session-local commands, generic Shared composition, factual backoff state, and active acceptance tests.

## Decisions Made

- The native adapter is generic over async I/O internally so managed behavior can be tested with a real tungstenite pair even when the sandbox forbids binding TCP listeners.
- A stale lease reports the terminal session's typed transport cause instead of a replacement identity or public generation counter.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Exposed the canonical share module**
- **Found during:** Task 1
- **Issue:** The plan requires `crate::streams::share::Shared`, but the module was private despite re-exporting its types.
- **Fix:** Made `streams::share` public while retaining existing root re-exports.
- **Files modified:** `src/streams/mod.rs`
- **Verification:** All-target tests and Clippy pass.

**2. [Environment] Used an in-memory tungstenite peer**
- **Found during:** Task 2
- **Issue:** The sandbox rejects local TCP listener creation with `Operation not permitted`.
- **Fix:** Exercised the actual native adapter with a real tungstenite client/server pair over `tokio::io::duplex`.
- **Files modified:** `src/transport/websocket.rs`, `src/transport/connection.rs`
- **Verification:** The managed premature-EOF integration test passes.

## Issues Encountered

- The executor sandbox could not write Git administrative metadata; the orchestrator performed the required commits after independently rerunning all targeted checks.

## Verification

- `cargo test --lib transport::connection -- --nocapture` — passed (5 tests)
- `cargo test --lib transport::websocket -- --nocapture` — passed (5 tests)
- `cargo test --all-targets` — passed (57 library tests)
- `cargo test --doc` — passed (2 doctests)
- `cargo fmt --all -- --check` — passed
- `cargo clippy --all-targets -- -D warnings` — passed

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- Runtime and test work for 02-06 is ready for plan 02-07.
- No blocking close-out action remains; orchestration owns commit and merge-back for this isolation mode.

## Self-Check: PASSED

All code acceptance and verification checks pass, but the mandatory atomic task and summary commits could not be written. `STATE.md` and `ROADMAP.md` were not modified, as instructed.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-03*
