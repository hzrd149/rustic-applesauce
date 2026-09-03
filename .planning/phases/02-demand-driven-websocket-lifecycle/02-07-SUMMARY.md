---
phase: 02-demand-driven-websocket-lifecycle
plan: 07
subsystem: testing
tags: [rust, tokio, websocket, nostr, lifecycle, regression]
requires:
  - phase: 02-demand-driven-websocket-lifecycle
    provides: finite session-local command ownership and one native WebSocket boundary through plan 02-06
provides:
  - Continuously compiled managed lifecycle regression coverage for all CONN requirements
  - Epoch-free relay request, publication, cleanup, malformed-input, and routing regressions
  - Structural enforcement against disabled core suites and lifecycle correlation APIs
affects: [phase-03, relay-protocol, connection-pool, release-validation]
actuals:
  tokens: 11313
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [active cfg-test regression suites, finite-tree ownership tests, production-region source audits]
key-files:
  created:
    - .planning/phases/02-demand-driven-websocket-lifecycle/02-07-SUMMARY.md
  modified:
    - src/transport/connection.rs
    - src/relay/protocol.rs
key-decisions:
  - "Retained lifecycle regressions assert finite session ownership and structural state, while generation-only fixtures are deleted rather than adapted."
  - "Production source audits stop at cfg(test), construct forbidden identifiers from fragments, and therefore cannot satisfy their own searches."
patterns-established:
  - "Core acceptance tests must enumerate at stable exact paths in addition to passing as part of the full suite."
  - "Replacement operations use separately constructed finite socket trees; terminal operations cannot consume replacement traffic."
requirements-completed: [CONN-01, CONN-02, CONN-03, CONN-04, CONN-05, CONN-06, CONN-07]
coverage:
  - id: D1
    description: Managed connection tests continuously prove inert construction, shared demand, keep-alive reuse, passive backoff, shutdown, lag, stale-command rejection, and abnormal EOF handling.
    requirement: CONN-01
    verification:
      - kind: integration
        ref: cargo test --lib transport::connection -- --nocapture
        status: pass
      - kind: integration
        ref: cargo test --all-targets
        status: pass
    human_judgment: false
  - id: D2
    description: Relay regressions prove terminal request and publication ownership, admission-scoped cleanup, malformed input, and message routing without lifecycle identifiers.
    requirement: CONN-05
    verification:
      - kind: integration
        ref: cargo test --lib relay::protocol -- --nocapture
        status: pass
      - kind: unit
        ref: relay::protocol::tests::terminal_publication_cannot_consume_replacement_acknowledgement
        status: pass
    human_judgment: false
  - id: D3
    description: Structural checks prevent always-false core test gates and public lifecycle correlation contracts from returning.
    requirement: CONN-04
    verification:
      - kind: unit
        ref: relay::protocol::tests::production_public_surface_has_no_lifecycle_correlation_identifiers
        status: pass
    human_judgment: false
duration: 20min
completed: 2026-09-03
status: complete
---

# Phase 02 Plan 07: Active Lifecycle Regression Coverage Summary

**Managed WebSocket and relay lifecycle suites now compile continuously, exercise finite epoch-free ownership, and fail structurally if core coverage is disabled again.**

## Performance

- **Duration:** 20 min
- **Started:** 2026-09-03T15:24:00Z
- **Completed:** 2026-09-03T15:44:39Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments

- Restored 24 managed connection tests under `cfg(test)`, including the four exact verifier-named cases and retained demand, keep-alive, backoff, shutdown, lag, saturation, command-boundary, and EOF regressions.
- Deleted the disabled generation-era relay fixture block and replaced it with active finite-tree request, publication, cleanup, malformed-frame, and routing coverage.
- Added production-region enforcement that rejects always-false core gates and public session, epoch, or generation correlation contracts without matching its own literals.

## Task Commits

The executor sandbox made the worktree Git administrative directory read-only, so the orchestrator created the required atomic task commits and this summary commit after verification.

1. **Task 1: Restore exported managed lifecycle coverage under cfg(test)** - `538414b`
2. **Task 2: Port relay regressions to finite-session ownership and seal the suite** - `6c99c40`
3. **Plan metadata:** orchestrator close-out commit

## Files Created/Modified

- `src/transport/connection.rs` - Activates and ports retained managed lifecycle tests while deleting obsolete session-ID assertions.
- `src/relay/protocol.rs` - Removes dead generation fixtures and adds active finite-tree relay ownership and structural regressions.
- `.planning/phases/02-demand-driven-websocket-lifecycle/02-07-SUMMARY.md` - Records plan outcomes and verification evidence.

## Decisions Made

- Retained behaviors were ported to the exported epoch-free managed path; tests whose only purpose was comparing lifecycle identifiers were removed.
- Request and publication retry evidence constructs a separate socket tree, proving the terminal operation ends before replacement traffic is admitted.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Removed obsolete generation fixtures wholesale**
- **Found during:** Task 2
- **Issue:** Enabling the historical relay suite exposed 34 compile errors from removed generation APIs and lifecycle-qualified message shapes.
- **Fix:** Deleted the retired fixture block and restored applicable behavior with finite epoch-free socket tests.
- **Files modified:** `src/relay/protocol.rs`
- **Verification:** Relay tests, all-target tests, doctests, format, Clippy, and structural searches pass.
- **Committed in:** Pending orchestrator commit because executor Git metadata is read-only.

**Total deviations:** 1 auto-fixed (1 Rule 1).
**Impact on plan:** The deletion is explicitly required by the plan and eliminates dead architecture rather than expanding scope.

## Issues Encountered

- The worktree source is writable, but its shared Git administrative directory is read-only. A normal commit with hooks failed while creating `index.lock`; no hooks were bypassed.
- The tasks were marked TDD, but their RED state was an existing disabled suite that failed compilation immediately when enabled. No standalone RED commit could be created because Git writes are blocked.

## Verification

- Required exact connection and relay test-name enumeration — passed.
- `cargo test --lib transport::connection -- --nocapture` — passed (24 tests).
- `cargo test --lib relay::protocol -- --nocapture` — passed (5 tests).
- `cargo test --all-targets` — passed (79 library tests; binary target also passed).
- `cargo test --doc` — passed (2 doctests).
- `cargo fmt --all -- --check` — passed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- Production-region search for always-false core gates and public lifecycle correlation identifiers — no matches.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- Phase 2 lifecycle behavior now has continuously active regression evidence and is ready for Phase 3 protocol work.
- The only remaining close-out action is orchestrator-owned commit/merge handling; `STATE.md` and `ROADMAP.md` were intentionally untouched.

## Self-Check: PASSED

- All key files exist.
- All task acceptance criteria and plan-level verification commands pass.
- Source and summary changes are present in the worktree; commit creation was attempted and is delegated to the orchestrator due to sandbox restrictions.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-03*
