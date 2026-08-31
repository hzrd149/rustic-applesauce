---
phase: 01-stream-contracts-and-client-surface
plan: 08
subsystem: client-facade
tags: [rust, scope-pruning, models, facade, client-only]
requires:
  - phase: 01-07
    provides: memory indexes and model registry removal with bounded retained model sources
provides:
  - Complete removal of deferred functional model projections
  - Client-oriented crate facade without memory, model, or store declarations and re-exports
  - Preserved event/filter domain values and Phase 1 stream exports
affects: [phase-01-plan-09, phase-01-plan-10, release-surface]
actuals:
  tokens: 2682
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [dependency-ordered source pruning, negative facade gate]
key-files:
  created: []
  modified:
    - src/models/event.rs
    - src/models/filters.rs
    - src/models/replaceable.rs
    - src/models/timeline.rs
    - src/lib.rs
key-decisions:
  - "Deferred model projections are removed wholesale rather than adapted to the v0.1 client surface."
  - "The crate facade retains event values and stream contracts while removing every store, memory, and model public name."
requirements-completed: [REL-01]
coverage:
  - id: D1
    description: "The deferred functional model source directory is absent."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "test ! -d src/models"
        status: pass
    human_judgment: false
  - id: D2
    description: "The crate facade exposes no memory, model, or store module or re-export."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "negative rg scan against src/lib.rs"
        status: pass
    human_judgment: false
duration: 3min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 8: Deferred Models and Data-Layer Facade Removal Summary

**Deferred functional models were deleted and the crate facade was narrowed to event values, Phase 1 streams, relay, and transport surfaces.**

## Performance

- **Duration:** 3 min
- **Completed:** 2026-08-31T17:18:24Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments

- Deleted the four remaining functional model projection implementations and their now-empty directory.
- Removed all memory, model, and store module declarations and public re-exports from `src/lib.rs`.
- Preserved shared event/filter values and the Phase 1 stream-contract facade.

## Task Commits

1. **Task 1: Remove remaining model projections** - `b55d594`
2. **Task 2: Narrow removed-layer facade** - `9f9355e`

## Files Removed or Modified

- `src/models/event.rs` - Removed deferred single-event projection.
- `src/models/filters.rs` - Removed deferred matching-event projection.
- `src/models/replaceable.rs` - Removed deferred replaceable-event projection.
- `src/models/timeline.rs` - Removed deferred timeline projection.
- `src/lib.rs` - Removed data-layer module declarations and public re-exports.

## Decisions Made

- Removed deferred model behavior wholesale instead of recreating store-backed behavior for v0.1.
- Kept event/filter domain values and stream contracts as the stable client-oriented foundation.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

- `cargo check --lib` could not parse `Cargo.toml` because the already-removed `benches/event_memory.rs` remains registered. Manifest cleanup belongs to a later Phase 1 plan, so this out-of-scope verification gap was recorded in `.planning/WINDOWS.md`.

## Verification

- `test ! -d src/models` - passed.
- Negative `rg` scan for public `memory`, `models`, or `store` declarations and re-exports in `src/lib.rs` - passed.
- `git diff --check` for both task changes - passed.
- `cargo check --lib` - not run to compilation because Cargo manifest parsing is blocked by the stale benchmark registration owned by a later plan.

## Known Stubs

None.

## User Setup Required

None.

## Next Phase Readiness

The deferred storage/model surface is absent and unreachable. Subsequent plans can migrate relay and transport imports and then clean the manifest before the full library compilation gate.

## Self-Check: PASSED

- All four declared model files and the `src/models` directory are absent.
- `src/lib.rs` contains no public memory, model, or store declaration or re-export.
- Both task commits are present in git history.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
