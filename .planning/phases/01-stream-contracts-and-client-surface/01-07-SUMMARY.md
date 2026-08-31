---
phase: 01-stream-contracts-and-client-surface
plan: 07
subsystem: memory-models
tags: [rust, scope-pruning, memory, models, client-only]
requires:
  - phase: 01-06
    provides: deferred demo and benchmark removal
provides:
  - Removal of deferred in-memory event indexes and routing implementations
  - Removal of the functional model registry and integration test harness
  - Preserved event/filter domain values and bounded next-plan model source inventory
affects: [phase-01-plan-08, phase-01-plan-10, release-surface]
actuals:
  tokens: 10927
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [dependency-ordered source pruning, exact absence gates, retained-domain assertion]
key-files:
  created: []
  modified:
    - src/memory/mod.rs
    - src/memory/event_memory.rs
    - src/memory/routed_event_memory.rs
    - src/models/mod.rs
    - src/models/tests.rs
key-decisions:
  - "Deferred memory indexes and the functional model harness are removed wholesale rather than adapted to the v0.1 client surface."
  - "Event/filter domain values and the four model implementation files remain for their explicitly assigned follow-up boundaries."
requirements-completed: [REL-01]
coverage:
  - id: D1
    description: "The deferred memory directory is absent while src/event.rs remains."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "test ! -d src/memory && test -e src/event.rs"
        status: pass
    human_judgment: false
  - id: D2
    description: "The model registry and test harness are absent while the four implementation sources remain."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "exact model path absence and retained-source gates"
        status: pass
    human_judgment: false
duration: 1min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 7: Memory and Model Harness Removal Summary

**Deferred memory indexes and the functional model harness were removed in an exact dependency-ordered slice while retaining event/filter values and the next-plan model implementations.**

## Performance

- **Duration:** 1 min
- **Completed:** 2026-08-31T17:14:57Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments

- Deleted the complete `src/memory` implementation tree, including its event index, router, and module exports.
- Deleted the functional model registry and its integration test harness without touching the four implementation files assigned to the next removal plan.
- Confirmed `src/event.rs` remains as the shared Nostr event/filter domain boundary.

## Task Commits

1. **Task 1: Remove memory index implementations** - `2f63b49`
2. **Task 2: Remove model registry and test harness** - `f695e36`

## Files Removed

- `src/memory/mod.rs`
- `src/memory/event_memory.rs`
- `src/memory/routed_event_memory.rs`
- `src/models/mod.rs`
- `src/models/tests.rs`

## Decisions Made

- Removed the deferred implementations wholesale instead of relocating or adapting their behavior.
- Preserved `src/event.rs` and the four model implementation files because later bounded plans own those surfaces.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None. The five plan-owned deletion files had no pre-existing working-tree modifications.

## Verification

- `test ! -d src/memory && test -e src/event.rs` - passed.
- `test ! -e src/models/mod.rs && test ! -e src/models/tests.rs` - passed.
- Exact retained checks for `src/models/event.rs`, `filters.rs`, `replaceable.rs`, and `timeline.rs` - passed.
- `git diff --check HEAD~2..HEAD` - passed.
- Compilation was intentionally not run because later Phase 1 plans own the temporarily stale crate facade and remaining model sources.

## User Setup Required

None.

## Next Phase Readiness

The memory tree and model harness are absent. Plan 08 can remove the four remaining deferred model implementation files, after which the later facade plan can narrow module declarations and re-exports.

## Self-Check: PASSED

- All five declared deferred files are absent.
- The `src/memory` directory is absent and `src/event.rs` exists.
- All four model implementation files assigned to the next plan remain present.
- Both task commits are present in git history.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
