---
phase: 01-stream-contracts-and-client-surface
plan: 11
subsystem: package-manifest
tags: [rust, cargo, package-identity, dependency-pruning, supply-chain]
requires:
  - phase: 01-10
    provides: sealed client-only crate and executable registries
provides:
  - Cargo package identity `rustic-applesauce` with crate imports `rustic_applesauce`
  - Regenerated lockfile containing only the retained client dependency graph
  - All-target compilation for the renamed package
affects: [phase-01-plan-12, packaging, release-metadata, public-api]
actuals:
  tokens: 5374
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [cargo-generated-lockfile, package-name-to-crate-import, dependency-graph-pruning]
key-files:
  created: []
  modified: [Cargo.toml, Cargo.lock, src/demos/relay_common.rs, src/demos/relay_websocket.rs, src/streams/driver.rs, src/streams/operation.rs]
key-decisions:
  - "The published package identity is `rustic-applesauce`, and all retained compiled imports and doctests use `rustic_applesauce`."
  - "Dependencies exclusive to removed benchmark, memory, and model code are absent from the direct and resolved Cargo graph."
patterns-established:
  - "Cargo owns lockfile regeneration after manifest identity or dependency changes; the lockfile is never edited manually."
requirements-completed: [REL-01]
coverage:
  - id: D1
    description: "Cargo metadata identifies the locked rustic-applesauce package identity."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "cargo metadata --no-deps --format-version 1 identity assertion"
        status: pass
    human_judgment: false
  - id: D2
    description: "The pruned lockfile and every retained target compile together."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "cargo check --all-targets and removed-package lockfile scan"
        status: pass
    human_judgment: false
duration: 3min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 11: Package Identity and Build Graph Summary

**The `rustic-applesauce` package now compiles across all retained targets from a Cargo-regenerated, client-only dependency graph.**

## Performance

- **Duration:** 3 min
- **Started:** 2026-08-31T17:36:30Z
- **Completed:** 2026-08-31T17:38:20Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments

- Renamed the Cargo package to `rustic-applesauce` and migrated retained compiled imports and doctests to `rustic_applesauce`.
- Removed direct dependencies used only by deleted benchmark, memory, and model code without adding packages.
- Regenerated `Cargo.lock` through Cargo, reducing the resolved graph from 185 packages to 87 packages.
- Verified the renamed package and every retained target compile from the consistent lockfile.

## Task Commits

1. **Task 1: Rename package and retained imports** - `0629fa1`
2. **Task 2: Regenerate and verify build graph** - `02ffa7f`

## Files Created/Modified

- `Cargo.toml` - Declares the locked package identity and pruned direct dependencies.
- `Cargo.lock` - Records the Cargo-regenerated retained dependency graph.
- `src/demos/relay_common.rs` - Imports the retained library through `rustic_applesauce`.
- `src/demos/relay_websocket.rs` - Imports the retained library through `rustic_applesauce`.
- `src/streams/driver.rs` - Uses the renamed crate in its public doctest.
- `src/streams/operation.rs` - Uses the renamed crate in its public doctest.

## Decisions Made

- Preserved all dependencies still referenced by the retained library or its all-target tests, including transitive `smallvec` required by the WebSocket stack.
- Removed `criterion`, `slotmap`, and `lru` from both the manifest and resolved graph because their owning benchmark or deferred implementations were removed earlier in Phase 1.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Migrated retained imports outside the incomplete declared file list**
- **Found during:** Task 1
- **Issue:** The plan named `src/main.rs` and `src/demos/mod.rs`, but the actual old crate imports lived in retained `relay_common`, `relay_websocket`, and stream doctest sources. Leaving them unchanged would violate D-01 and break executable or doctest compilation once targets are enabled.
- **Fix:** Updated every retained compiled import and doctest from `nostr_streams` to `rustic_applesauce`; no deleted, unregistered demo source was repaired.
- **Files modified:** `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs`, `src/streams/driver.rs`, `src/streams/operation.rs`
- **Verification:** Old-name scan across retained compiled source returns no matches; `cargo check --all-targets` passes.
- **Committed in:** `0629fa1`

---

**Total deviations:** 1 auto-fixed blocking issue
**Impact on plan:** The additional edits complete the locked identity migration without expanding the package surface.

## Issues Encountered

None.

## Verification

- `cargo metadata --no-deps --format-version 1` package identity assertion - passed.
- `cargo check --all-targets` - passed.
- Removed-package scan for `nostr-streams`, `criterion`, `slotmap`, and `lru` in `Cargo.lock` - passed.
- Retained source scan for `nostr_streams` imports - passed with no matches.
- `cargo fmt --all -- --check` - passed.
- `git diff --check` - passed.

## User Setup Required

None.

## Next Phase Readiness

The package identity and dependency graph are release-consistent. Plan 12 can update release documentation and metadata against the final `rustic-applesauce` client surface.

## Self-Check: PASSED

- All six modified files exist.
- Task commits `0629fa1` and `02ffa7f` are present in git history.
- Both task verification gates and the plan-level all-target check pass.
- No stubs, skipped tests, unrun verification, or new threat surfaces were introduced.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
