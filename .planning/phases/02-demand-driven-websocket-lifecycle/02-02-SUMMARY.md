---
phase: 02-demand-driven-websocket-lifecycle
plan: 02
subsystem: streams-transport
tags: [rust, tokio, backoff, tap, passive-observation, cancellation]
requires:
  - phase: 02-demand-driven-websocket-lifecycle
    provides: Cold finite WebSocket sessions and demand-driven sharing
provides:
  - Passive deterministic construction cooldown with stable-session reset
  - Transparent synchronous tap lifecycle operator
  - Focused passive backoff observation and pending-handshake shutdown coverage
affects: [typed-relay-operations, relay-pool]
actuals:
  tokens: 3473
  tasks: 3
  commits: 6
tech-stack:
  added: []
  patterns: [drop-cancellable timer gates, focused latest-value state, transparent tap wrapper]
key-files:
  created: []
  modified: [src/streams/operators.rs, src/streams/mod.rs, src/transport/connection.rs]
key-decisions:
  - "Construction cooldown remains inert until an existing caller awaits the gate."
  - "Successful open starts stability accounting but does not immediately erase failure history."
patterns-established:
  - "Passive gates: timers exist only inside caller-owned futures and cannot construct work after cancellation."
  - "Passive state: observation subscribes only to focused Latest subjects, never the transport tree."
requirements-completed: [CONN-02, CONN-03, CONN-04, CONN-05, CONN-06]
coverage:
  - id: D1
    description: "Classified failures advance deterministic bounded construction cooldown and only a stable session resets history."
    requirement: CONN-04
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#stable_session_resets_bounded_backoff"
        status: pass
      - kind: unit
        ref: "src/transport/connection.rs#cooldown_wait_is_cancelled_when_all_demand_drops"
        status: pass
    human_judgment: false
  - id: D2
    description: "Tap observes values and lifecycle termination while preserving the original stream values."
    requirement: CONN-06
    verification:
      - kind: unit
        ref: "src/streams/operators.rs#tap_preserves_values_and_observes_all_terminal_paths"
        status: pass
    human_judgment: false
  - id: D3
    description: "Focused state observation is demand-free and shutdown cancels an in-progress handshake without late effects."
    requirement: CONN-05
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#state_observation_is_passive_during_idle_and_cooldown"
        status: pass
      - kind: unit
        ref: "src/transport/connection.rs#pending_handshake_shutdown_releases_resources_without_late_effects"
        status: pass
    human_judgment: false
duration: 4min
completed: 2026-09-02
status: complete
---

# Phase 02 Plan 02: Passive Backoff and State Composition Summary

**Caller-owned bounded cooldown, transparent tap hooks, and focused demand-free state observation now compose around managed WebSocket lifecycle work.**

## Performance

- **Duration:** 4 min
- **Started:** 2026-09-02T19:02:04Z
- **Completed:** 2026-09-02T19:06:07Z
- **Tasks:** 3
- **Files modified:** 3

## Accomplishments

- Added a cloneable passive construction gate with deterministic capped exponential delay, drop cancellation, and 60-second stable-session reset semantics.
- Added a generic transparent tap wrapper that synchronously observes values, completion, and cancellation without changing delivery.
- Added focused latest-value backoff observation and deterministic pending-handshake shutdown coverage while keeping observers demand-free.

## Task Commits

1. **Task 1: Gate requested socket construction with passive stable-reset backoff** - `cc5152f` (RED), `0dfdfea` (GREEN)
2. **Task 2: Publish focused passive state through generic taps** - `615bc26` (RED), `e0abe46` (GREEN)
3. **Task 3: Recompose the managed public connection without supervisor epochs** - `c8e7eb3` (RED), `eb749c2` (GREEN)

## Files Created/Modified

- `src/transport/connection.rs` - Passive cooldown memory, focused backoff state, and deterministic cancellation/state tests.
- `src/streams/operators.rs` - Transparent generic tap operator and lifecycle coverage.
- `src/streams/mod.rs` - Curated public tap export.

## Decisions Made

- Cooldown state is authoritative under a mutex; sleep is only a wakeup and callers re-check the deadline after waking.
- Stability reset is explicit and session-relative, preventing handshake success from prematurely clearing accumulated failure pressure.
- Backoff observation is a separate latest-value subject with no socket subscription or ref-count edge.

## Deviations from Plan

### Compatibility Constraint

**1. Legacy epoch-bearing relay integration remains compiled**
- **Found during:** Task 3
- **Issue:** `src/relay/protocol.rs`, outside this parallel plan's file ownership, still consumes the existing epoch-bearing managed socket contract.
- **Handling:** Added the new epoch-free focused `BackoffState` surface and shutdown boundary without editing the sibling-owned relay integration. Full removal of the compatibility API must be coordinated with its protocol consumer.
- **Files modified:** None outside plan ownership.
- **Verification:** All-target tests and warnings-denied Clippy pass.

---

**Total deviations:** 1 compatibility constraint documented.
**Impact on plan:** Passive backoff, tap, state, and shutdown deliverables are complete; the legacy aggregate connection API remains available until its relay consumer migrates.

## Issues Encountered

- The current relay protocol still validates epoch-correlated operation behavior, so deleting the compatibility surface in this isolated plan would break a file explicitly outside its ownership boundary.

## User Setup Required

None - no external service configuration required.

## Known Stubs

None.

## Verification

- `cargo test --lib transport::connection -- --nocapture` - 17 passed.
- `cargo test --all-targets` - 81 passed.
- `cargo test --doc` - 2 passed.
- `cargo fmt --all -- --check` - passed.
- `cargo clippy --all-targets -- -D warnings` - passed.

## Next Phase Readiness

Phase 3 can consume passive backoff/state and migrate the remaining relay epoch compatibility surface as it introduces operation-scoped retry.

## Self-Check: PASSED

- All three modified implementation files exist.
- All six TDD task commits exist on the assigned worktree branch.
- Every plan verification and repository-wide quality command passed.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-02*
