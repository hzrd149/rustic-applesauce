---
phase: 01-stream-contracts-and-client-surface
plan: 01
subsystem: streams
tags: [rust, futures, lazy-streams, raii, fused-stream]
requires: []
provides:
  - Lazy cloneable operation specifications with independent single-use executions
  - First-poll lease acquisition and exact RAII release
  - Typed one-shot activation failure and fused termination
affects: [phase-2-transport, relay-operations, public-api]
actuals:
  tokens: 2869
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [inert specification and single-use stream, opaque RAII demand lease]
key-files:
  created: [src/streams/operation.rs]
  modified: [src/streams/mod.rs, src/lib.rs]
key-decisions:
  - "OperationSpec stores an Arc-backed activator so cloning remains inert without imposing Clone bounds on operation types."
  - "Operation retains an opaque lease only in its active state and transitions before emitting terminal activation failure."
patterns-established:
  - "Lazy operation: activate constructs a cursor; first poll acquires demand."
  - "Terminal transition precedes outward observation, preventing reacquisition."
requirements-completed: [STRM-01, STRM-02, STRM-03]
coverage:
  - id: D1
    description: "Inert specifications create independent first-poll-activated operation streams with exact lease release."
    requirement: STRM-01
    verification:
      - kind: unit
        ref: "cargo test --lib streams::operation"
        status: pass
    human_judgment: false
  - id: D2
    description: "Activation failure is typed, emitted once, and permanently fused."
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "streams::operation::tests::activation_failure_is_emitted_once_then_fused"
        status: pass
    human_judgment: false
  - id: D3
    description: "The operation contract is available from the namespaced public facade with selective root exports."
    requirement: STRM-02
    verification:
      - kind: other
        ref: "cargo check --lib && cargo test --doc"
        status: pass
    human_judgment: false
duration: 8min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 1: Lazy Operation Tracer Summary

**Lazy single-consumer streams now acquire opaque demand on first poll, release it exactly once, and fuse every terminal path.**

## Performance

- **Duration:** 8 min
- **Started:** 2026-08-31T17:38:00Z
- **Completed:** 2026-08-31T17:46:00Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments

- Added inert, cloneable `OperationSpec` values that create independent non-cloneable operations.
- Added first-poll activation with typed failure, opaque RAII lease ownership, and permanent fusion.
- Published the operation contract through `streams` with a compiling inert-construction example.

## Task Commits

1. **Task 1: Trace one operation from inert construction through activation and release** - `25faf89`
2. **Task 2: Expose the tracer through the minimal stream facade** - `02fa451`

## Files Created/Modified

- `src/streams/operation.rs` - Lazy operation state machine, public API documentation, and lifecycle tests.
- `src/streams/mod.rs` - Canonical namespaced operation exports.
- `src/lib.rs` - Selective common stream-contract re-exports.

## Decisions Made

- Used a type-erased `Arc` activator to keep specifications cheaply cloneable and entirely inert.
- Kept lease ownership private in the active state so ordinary Rust drop semantics enforce cancellation and release.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

The unqualified `cargo test streams::operation` initially exposed the intentionally temporary dependency of existing demos on broad root exports. Task 1 was verified before narrowing the facade; Task 2 then passed its required library checks and doctest. Later removal plans delete those deferred demos.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

Ready for 01-02 bounded multi-listener delivery. Full all-target compilation remains intentionally deferred across the destructive-removal plans.

## Self-Check: PASSED

- Key files exist.
- Both task commits are present.
- All operation unit tests, library checks, and doctests pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
