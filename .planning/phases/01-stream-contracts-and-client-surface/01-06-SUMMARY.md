---
phase: 01-stream-contracts-and-client-surface
plan: 06
subsystem: demos
tags: [rust, scope-pruning, demos, benchmarks, client-only]
requires:
  - phase: 01-05
    provides: client-only relay protocol boundary
provides:
  - Removal of deferred Unix, JSONL, nak, server, and store/model demo sources
  - Removal of the deferred event-memory benchmark source
  - Preserved WebSocket client demo for later registry migration
affects: [phase-01-plan-10, phase-01-plan-11, release-surface]
actuals:
  tokens: 6359
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [dependency-ordered source pruning, positive retained-boundary verification]
key-files:
  created: []
  modified:
    - src/demos/relay_unix.rs
    - src/demos/relay_jsonl.rs
    - src/demos/relay_nak.rs
    - src/demos/serve_jsonl.rs
    - src/demos/serve_nak.rs
    - src/demos/timeline_nak.rs
    - src/demos/watch_demo.rs
    - benches/event_memory.rs
key-decisions:
  - "Deferred executable and benchmark sources are removed rather than repaired against the v0.1 client facade."
  - "The WebSocket client demo remains intact for the registry migration owned by Plan 10."
requirements-completed: [REL-01]
coverage:
  - id: D1
    description: "Eight deferred demo and benchmark source files are absent."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "exact eight-path test ! -e gate"
        status: pass
    human_judgment: false
  - id: D2
    description: "The retained WebSocket client demo remains present."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "test -e src/demos/relay_websocket.rs"
        status: pass
    human_judgment: false
duration: 2min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 6: Deferred Demo and Benchmark Removal Summary

**The deferred Unix, JSONL, `nak`, server, store/model demo, and event-memory benchmark sources were removed while retaining the WebSocket client demo.**

## Performance

- **Duration:** 2 min
- **Completed:** 2026-08-31T17:11:44Z
- **Tasks:** 2
- **Files modified:** 8

## Accomplishments

- Deleted all seven deferred executable demo sources without adapting or replacing their later-layer behavior.
- Deleted the event-memory Criterion benchmark source, which has no analog in the retained v0.1 client scope.
- Confirmed `src/demos/relay_websocket.rs` remains for the registry cleanup assigned to Plan 10.

## Task Commits

1. **Task 1: Remove deferred executable and benchmark entry points** - `a4ac117`
2. **Task 2: Verify retained WebSocket demo boundary** - `13701ff`

## Files Removed

- `src/demos/relay_unix.rs`
- `src/demos/relay_jsonl.rs`
- `src/demos/relay_nak.rs`
- `src/demos/serve_jsonl.rs`
- `src/demos/serve_nak.rs`
- `src/demos/timeline_nak.rs`
- `src/demos/watch_demo.rs`
- `benches/event_memory.rs`

## Decisions Made

- Removed the deferred sources wholesale instead of repairing them against the evolving client facade.
- Left the stale demo module declarations and Cargo benchmark registration untouched because Plans 10 and 11 explicitly own those migrations.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

Three files scheduled for deletion contained pre-existing rustfmt-only import changes from an earlier phase task. Their owner confirmed that the planned deletions superseded those formatting changes, so no independent user work was lost.

## Verification

- Exact eight-file absence gate - passed.
- Retained `src/demos/relay_websocket.rs` presence gate - passed.
- Deleted registry declaration inventory - confirmed in `src/demos/mod.rs` for Plan 10.
- `git diff --check HEAD~2..HEAD` - passed.
- Compilation was intentionally not run because Plans 10 and 11 own the temporarily stale module registry and Cargo benchmark target.

## User Setup Required

None.

## Next Phase Readiness

The deferred executable and benchmark source slice is absent. Plan 10 can remove its demo registry routes, and Plan 11 can remove the obsolete benchmark target and dependencies.

## Self-Check: PASSED

- All eight declared deferred paths are absent.
- `src/demos/relay_websocket.rs` exists.
- Both task commits are present in git history.
- No replacement deferred entry point was introduced.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
