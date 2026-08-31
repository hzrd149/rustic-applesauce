---
phase: 01-stream-contracts-and-client-surface
plan: 04
subsystem: store
tags: [rust, scope-pruning, observable-store, v0.2-deferral]
requires:
  - phase: 01-03
    provides: deterministic shared-driver shutdown contract
provides:
  - Removal of the deferred observable-store implementation slice
  - Exact remaining crate-facade store reference inventory for Plan 08
affects: [phase-01-plan-07, phase-01-plan-08, v0.2-event-store]
tech-stack:
  added: []
  patterns: [dependency-ordered source pruning, exact deletion gate]
key-files:
  created: []
  modified:
    - src/store/mod.rs
    - src/store/adapter.rs
    - src/store/backend.rs
    - src/store/change.rs
    - src/store/sync.rs
key-decisions:
  - "The observable-store implementation remains deferred wholesale to v0.2 rather than being adapted to Phase 1 stream contracts."
  - "Facade, memory, model, and demo references remain for their dependency-ordered removal in later Phase 1 plans."
actuals:
  tokens: 4723
  tasks: 2
  commits: 2
requirements-completed: [REL-01]
duration: 4min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 4: Deferred Observable-Store Removal Summary

**The five-file observable-store implementation was removed intact, leaving an exact crate-facade inventory for dependency-ordered cleanup without recreating deferred v0.2 behavior.**

## Performance

- **Duration:** 4 min
- **Completed:** 2026-08-31
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments

- Deleted all five planned `src/store` implementation files, removing 610 lines of deferred observable-store code.
- Confirmed the `src/store` directory is absent and no replacement store API was introduced.
- Preserved `src/lib.rs`, memory indexes, models, demos, and retained event/filter values for their later dependency-ordered plans.
- Recorded every remaining `src/lib.rs` store reference for Plan 08.

## Task Commits

1. **Task 1: Remove the observable store layer** - `dbacbff`
2. **Task 2: Verify the store removal boundary** - `5747d7f`

## Files Removed

- `src/store/mod.rs` - Observable store traits and public module boundary.
- `src/store/adapter.rs` - Synchronous-to-asynchronous store adapter.
- `src/store/backend.rs` - Store backend contract.
- `src/store/change.rs` - Observable change and insertion outcomes.
- `src/store/sync.rs` - Synchronous observable-store wrapper.

## Facade Inventory for Plan 08

The following `src/lib.rs` references remain intentionally unchanged:

- Line 17: `pub mod store;`
- Lines 37-40: the `pub use store::{...};` block re-exporting `AsyncEventStore`, `AsyncEventStoreWrite`, `AsyncStore`, `AsyncStoreError`, `EventStoreBackend`, `StoreChange`, `StoreInsertOutcome`, `SyncEventStore`, `SyncEventStoreWrite`, `SyncStore`, `evictions`, `ingest`, and `inserts`.

These references will not compile after this deletion slice by itself; removing them is explicitly owned by Plan 08 after Plans 07 and 08 remove the dependent memory/model surfaces.

## Decisions Made

- Removed the store layer rather than spending v0.1 work repairing APIs deferred to v0.2.
- Kept the deletion boundary exact: no facade, memory, model, demo, event, or filter source was modified.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## Verification

- Exact five-file absence gate - passed.
- `test ! -d src/store` - passed.
- `rg -n 'store' src/lib.rs` - passed and returned only the module declaration, store re-export block, and associated documentation.
- Scope check of `src/lib.rs`, `src/memory`, and `src/models` - no plan-owned modifications.
- Compilation was not run because the plan explicitly assigns the temporary facade break and its removal to downstream Plans 08-11.

## User Setup Required

None.

## Next Phase Readiness

The deferred store implementation is absent. Plans 07 and 08 can now remove dependent memory/model sources and the recorded facade references in dependency order.

## Self-Check: PASSED

- All five declared store files and the `src/store` directory are absent.
- Both task commits are present in git history.
- The exact post-deletion facade inventory is recorded above.
- No replacement store implementation or out-of-scope source change was introduced.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
