---
phase: 02-demand-driven-websocket-lifecycle
plan: 08
subsystem: transport
tags: [rust, tokio, websocket, streams, lifecycle]
requires:
  - phase: 02-07
    provides: Active finite-session lifecycle regression coverage
provides:
  - Shared-owned cold finite WebSocket session construction and disposal
  - Atomic live-state and session-command snapshot acquisition
  - Deterministic five-class stale-work schedule backstop
affects: [nip01, relay-pool, lifecycle-verification]
actuals:
  tokens: 5635
  tasks: 2
  commits: 0
tech-stack:
  added: []
  patterns: [shared-owned finite resource, atomic session snapshot, cooperative teardown]
key-files:
  created: [.planning/phases/02-demand-driven-websocket-lifecycle/02-08-SUMMARY.md]
  modified: [src/streams/share.rs, src/transport/connection.rs]
key-decisions:
  - "The explicit SocketDriver owns shutdown and handle lifetime, while the Shared cold factory exclusively constructs and drives each physical session."
  - "Connection state and the matching command endpoint are published and captured under one session snapshot lock."
patterns-established:
  - "Finite duplex generations close cooperatively on idle or shutdown before Shared discards their source task."
requirements-completed: [CONN-01, CONN-02, CONN-03, CONN-04, CONN-05, CONN-06, CONN-07]
coverage:
  - id: D1
    description: "Generic Shared owns the exported managed WebSocket finite session."
    requirement: CONN-02
    verification:
      - kind: integration
        ref: "src/transport/connection.rs#exported_managed_shared_factory_owns_finite_session"
        status: pass
    human_judgment: false
  - id: D2
    description: "Open state and command sender acquisition remain coherent across terminal races."
    requirement: CONN-05
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#wait_open_captures_sender_from_same_live_session"
        status: pass
    human_judgment: false
  - id: D3
    description: "Old session work cannot reach replacement sessions across five deterministic schedule classes."
    requirement: CONN-05
    verification:
      - kind: integration
        ref: "src/transport/connection.rs#finite_session_schedule_backstop_never_reaches_replacement"
        status: pass
    human_judgment: false
duration: 22min
completed: 2026-09-03
status: complete
---

# Phase 2 Plan 08: Shared-Owned WebSocket Sessions Summary

**Managed WebSocket transports, event delivery, and bounded command endpoints now live inside the generic Shared finite generation, with coherent sender capture and deterministic stale-work isolation evidence.**

## Performance

- **Duration:** 22 min
- **Started:** 2026-09-03T16:48:00Z
- **Completed:** 2026-09-03T17:10:39Z
- **Tasks:** 2
- **Files modified:** 2 production files

## Accomplishments

- Replaced the hollow pending Shared source with a cold factory that connects, owns, drives, and closes the real finite WebSocket session.
- Made open lifecycle state and its session-local command sender one atomically captured snapshot, preventing `wait_open` from succeeding with an absent endpoint.
- Added an exact-name paused-time schedule backstop covering terminal-before-send, send-before-terminal, shutdown-during-send, demand-drop-during-connect, and renewed-demand-after-terminal.

## Task Commits

Normal commits with hooks were attempted for both tasks but could not create the shared worktree `index.lock` because the Git administrative directory is mounted read-only.

1. **Task 1: Put one real managed WebSocket session inside Shared ownership** - commit blocked by read-only Git metadata
2. **Task 2: Add a held-out finite-resource schedule backstop** - commit blocked by read-only Git metadata

## Files Created/Modified

- `src/streams/share.rs` - Adds narrow crate-internal demand lifecycle hooks and explicit current-generation cancellation.
- `src/transport/connection.rs` - Moves real session construction into Shared, introduces the atomic session snapshot, and adds ownership/race/schedule regressions.
- `.planning/phases/02-demand-driven-websocket-lifecycle/02-08-SUMMARY.md` - Records plan results and verification evidence.

## Decisions Made

- Kept `SocketDriver` explicit as the owner of permanent shutdown and handle lifetime without allowing it to construct a parallel transport resource.
- Used a crate-internal Shared lifecycle hook rather than exposing a public generation, epoch, or session identifier.
- Performed idle and shutdown closure cooperatively inside the Shared-owned source so bounded WebSocket close semantics remain active.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Preserved cooperative close during Shared reset**
- **Found during:** Task 1
- **Issue:** Directly aborting a Shared source at idle disposal dropped the transport without polling its bounded close path.
- **Fix:** Moved idle and shutdown selection into the Shared-owned finite session future so close completes before terminal reset.
- **Files modified:** `src/streams/share.rs`, `src/transport/connection.rs`
- **Verification:** Shutdown, keep-alive, all-target, doctest, format, and Clippy gates pass.
- **Committed in:** Commit blocked by read-only Git metadata.

**Total deviations:** 1 auto-fixed (1 Rule 1 bug).
**Impact on plan:** The fix is required to preserve the locked bounded teardown behavior; no public API or scope expansion was introduced.

## Issues Encountered

- The source worktree is writable, but `/home/user/Projects/rustic-applesauce/.git/worktrees/agent-p08-1788452645-1026422` is read-only. Normal `git commit` attempts with hooks failed creating `index.lock`; `--no-verify` and main-checkout operations were not used.

## Verification

- Exact ownership factory test — passed.
- Exact coherent sender acquisition test — passed.
- Generic `streams::share` suite — passed (8 tests).
- Connection suite — passed (26 tests including schedule backstop).
- Exact schedule backstop enumeration and execution — passed.
- `cargo test --all-targets` — passed (81 library tests).
- `cargo test --doc` — passed (2 doctests).
- `cargo fmt --all -- --check` — passed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- Structural inspection confirms the production constructor uses `new_with_lifecycle(managed_session_stream(...))`; no permanent-pending Shared placeholder is present.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- Shared finite-session ownership and stale-work isolation are ready for downstream NIP-01 operation composition.
- The orchestrator must commit the completed worktree changes because this executor cannot write shared Git metadata.
- `STATE.md` and `ROADMAP.md` were intentionally not modified.

## Self-Check: PASSED

- All key files exist.
- Every task acceptance criterion and plan-level verification command passes.
- `STATE.md` and `ROADMAP.md` remain untouched.
- Source and summary changes are complete in the worktree; only Git commit creation is blocked by filesystem permissions.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-03*
